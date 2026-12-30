"""Versioned metadata registry Streamlit UI. Demo is local-only; production trusts Apps ingress."""
import os, json, logging, difflib
from pathlib import Path
import streamlit as st
from registry.model import KINDS,TYPE_KINDS,PLATFORM_KINDS,Invalid,Forbidden,Conflict,new_id
from registry.store import SQLiteStore,DeltaStore
from registry.service import Registry
from registry.demo import seed_graph,examples

ROOT=Path(__file__).parent
st.set_page_config(page_title="Versioned metadata registry",page_icon="🗂️",layout="wide")
st.markdown("""<style>.block-container{max-width:1350px;padding-top:2rem}[data-testid=stMetric]{background:#fff;border:1px solid #dfe5ec;padding:15px;border-radius:12px}</style>""",unsafe_allow_html=True)
def pretty(p): return json.dumps(p,indent=2,sort_keys=True,ensure_ascii=False)
def error(e):
    if isinstance(e,(Invalid,Forbidden,Conflict,ValueError)): st.error(str(e))
    else:
        logging.error("Registry failed: %s",type(e).__name__)
        st.error("Operation failed. Refresh and contact platform operations.")
bundles=json.loads((ROOT/"runtime_bundles.json").read_text())
try:
    mode=os.environ.get("REGISTRY_MODE","databricks")
    if mode=="demo":
        st.sidebar.warning("LOCAL DEMO · simulated identities")
        actor=st.sidebar.selectbox("Identity",["hr.author","hr.approver","hr.viewer","platform.author","platform.approver","finance.author","finance.approver","hr.dual"])
        store=SQLiteStore(os.environ.get("REGISTRY_DEMO_DB",str(ROOT/"demo.db")))
        store.seed()
        if st.sidebar.button("Install sample version graph"):
            seed_graph(store,bundles); st.sidebar.success("Sample graph installed.")
    elif mode=="databricks":
        actor=st.context.headers.get("X-Forwarded-User")
        if not actor: raise Forbidden("Databricks Apps authenticated identity required.")
        store=DeltaStore()
    else: raise Invalid("Unknown registry mode.")
    reg=Registry(store,actor,bundles); acl=reg.access()
    if not acl: raise Forbidden("No metadata access assigned.")
    if st.session_state.get("identity")!=actor:
        for k in list(st.session_state):
            if k.startswith(("edit_","review_")): del st.session_state[k]
        st.session_state["identity"]=actor
except Exception as e:
    st.title("Versioned metadata registry"); error(e); st.stop()
st.sidebar.title("Metadata control plane")
st.sidebar.caption("VERSIONED CONFIGURATION")
st.sidebar.write(actor)
for team,role in sorted(acl): st.sidebar.caption(f"{team} · {role}")
pages=["Version catalogue","Pipeline releases"]
if any(r=="AUTHOR" for _,r in acl): pages.append("Register version")
if any(r=="APPROVER" for _,r in acl): pages.append("Review queue")
page=st.sidebar.radio("Workspace",pages,label_visibility="collapsed")
st.sidebar.divider()
st.sidebar.caption("Approval never changes a deployed pipeline's fixed version.")

def rows(kind=None,status=None,obj=None,key="page"):
    n=st.number_input("Page",min_value=1,value=1,step=1,key=key)
    return reg.list(kind=kind,status=status,object_id=obj or None,offset=(int(n)-1)*200)
def view_table(records):
    st.dataframe([{"Object":r["object_id"],"Version UUID":r["version_id"],"State":r["status"],
                    "Parent":r["parent_version_id"],"Submitted by":r["submitted_by"],"Submitted at":r["submitted_at"]}
                   for r in records],hide_index=True,use_container_width=True)
def inspect(v):
    r=reg.read(v); st.json(json.loads(r["payload_json"]),expanded=False)
    st.caption(f'Payload SHA-256: {r["payload_hash"]}')
    st.write(f"Submitted by {r['submitted_by']} at {r['submitted_at']} — {r['submit_reason']}")
    if r["decided_by"]: st.write(f"{r['status']} by {r['decided_by']} at {r['decided_at']} — {r['decision_reason']}")
    return r

try:
    if page=="Version catalogue":
        st.title("Version catalogue")
        st.caption("Every configuration version is retained. Filter by setting kind or exact logical object ID.")
        a,b,c=st.columns(3)
        k=a.selectbox("Setting kind",["All",*KINDS]); state=b.selectbox("Status",["All","APPROVED","PENDING","REJECTED"])
        obj=c.text_input("Object ID (optional)",placeholder="hr:FRESHNESS:employees_freshness")
        records=rows(None if k=="All" else k,None if state=="All" else state,obj,"catalog_page")
        view_table(records); st.caption("200 records per page.")
        if records:
            v=st.selectbox("Inspect version",[r["version_id"] for r in records],format_func=lambda v:next(r["object_id"]+" · "+v[:8] for r in records if r["version_id"]==v))
            r=inspect(v)
            st.download_button("Export version JSON",pretty(r),v+".json","application/json")
    elif page=="Register version":
        st.title("Register a configuration version")
        st.caption("A new version never overwrites a previous payload. Reference approved dependency versions by exact UUID.")
        author_teams=sorted(t for t,r in acl if r=="AUTHOR" and t!="platform")
        platform=("platform","AUTHOR") in acl
        allowed=[k for k in KINDS if (platform if k in PLATFORM_KINDS else bool(author_teams))]
        kind=st.selectbox("Setting kind",allowed)
        if kind in TYPE_KINDS: team="platform"; st.caption("Global platform type registry")
        elif kind=="RESOURCE": team=st.text_input("Business team ID",value="hr")
        else: team=st.selectbox("Business team",author_teams)
        object_name=st.text_input("Logical object name",placeholder="employees_freshness")
        parent=st.text_input("Parent version UUID (blank for initial registration)",placeholder="Approved version UUID")
        if st.button("Load configuration editor",type="primary"):
            if parent:
                old=reg.read(parent)
                if old["status"]!="APPROVED" or old["object_id"]!=f"{team}:{kind}:{object_name}":
                    raise Invalid("Parent must be an approved version of this exact object.")
                initial=json.loads(old["payload_json"])
            else:
                initial=next((p for k,t,o,l,p in examples() if k==kind),{})
                # Synthetic demo references are placeholders in production. Never silently publish them.
            st.session_state["edit_snapshot"]=(kind,team,object_name,parent,initial,new_id())
        edit=st.session_state.get("edit_snapshot")
        if edit and edit[:4]==(kind,team,object_name,parent):
            _,_,_,_,initial,version_id=edit
            st.info(f"New version ID: {version_id} · Previous version remains unchanged.")
            with st.expander("Find approved dependency UUIDs",expanded=True):
                ref_kind=st.selectbox("Dependency type",["SOURCE_TYPE","DESTINATION_TYPE","RULE_TYPE","RESOURCE","SOURCE","DESTINATION","SCHEMA","FRESHNESS","RULE","PIPELINE"])
                ref_obj=st.text_input("Exact object ID filter",key="edit_ref_obj")
                ref_records=reg.list(kind=ref_kind,status="APPROVED",object_id=ref_obj or None)
                if ref_records: view_table(ref_records)
                else: st.caption("No visible approved versions of this kind.")
            if not parent: st.caption("Template contains synthetic example values. Replace them with your actual authorized version IDs and business settings.")
            with st.form("edit_form_"+version_id):
                body=st.text_area("Configuration JSON",pretty(initial),height=450)
                reason=st.text_area("Change justification",max_chars=500)
                send=st.form_submit_button("Submit version for approval",type="primary")
            if send:
                r=reg.submit(kind,team,object_name,json.loads(body),parent or None,version_id,reason)
                st.success("Submission recorded: "+r["version_id"])
                del st.session_state["edit_snapshot"]
    elif page=="Review queue":
        st.title("Independent approval")
        records=rows(status="PENDING",key="review_page")
        records=[r for r in records if (reg.policy_team(r["kind"],r["team_id"]),"APPROVER") in acl]
        view_table(records)
        if records:
            v=st.selectbox("Review version",[r["version_id"] for r in records],format_func=lambda v:next(r["object_id"]+" · "+v[:8] for r in records if r["version_id"]==v))
            if st.button("Load version for review",type="primary"):
                r=reg.read(v); st.session_state["review_snapshot"]=(v,r)
            loaded=st.session_state.get("review_snapshot")
            if loaded and loaded[0]==v:
                r=loaded[1]; p=json.loads(r["payload_json"]); previous={}
                if r["parent_version_id"]: previous=json.loads(reg.read(r["parent_version_id"])["payload_json"])
                st.subheader("Change against parent")
                st.code("\n".join(difflib.unified_diff(pretty(previous).splitlines(),pretty(p).splitlines(),fromfile="Parent",tofile="Proposed",lineterm="")) or "Identical payload",language="diff")
                if r["compiled_json"]:
                    st.subheader("Frozen dependency snapshot")
                    st.json(json.loads(r["compiled_json"]),expanded=False)
                st.caption(f'Author: {r["submitted_by"]} · Reason: {r["submit_reason"]}')
                with st.form("review_form_"+v):
                    decision=st.radio("Decision",["Approve","Reject"],horizontal=True)
                    reason=st.text_area("Decision rationale")
                    check=st.checkbox("I reviewed dependencies, permissions, change impact and runtime compatibility.")
                    confirm=st.form_submit_button("Record decision",type="primary",disabled=r["submitted_by"]==actor)
                if confirm:
                    if not check: raise Invalid("Complete the review confirmation.")
                    decided=reg.decide(v,decision=="Approve",reason)
                    st.success(decided["status"]+" — "+v+" (no deployment changed)")
                    del st.session_state["review_snapshot"]
    elif page=="Pipeline releases":
        st.title("Pipeline releases")
        st.caption("Approved release is deployable, not automatically deployed. Use the exact pipeline version as a Databricks Job parameter.")
        obj=st.text_input("Pipeline object ID",placeholder="hr:PIPELINE:employees_pipeline")
        records=rows("PIPELINE","APPROVED",obj,"release_page")
        view_table(records)
        if records:
            v=st.selectbox("Select immutable release",[r["version_id"] for r in records])
            r=reg.read(v); snap=json.loads(r["compiled_json"])
            p=snap["pipeline"]
            if not p["enabled"]: st.warning("Disabled release — runtime will not load it.")
            cols=st.columns(3); cols[0].metric("Pinned dependencies",len(snap["dependencies"])); cols[1].metric("DQ rules",len(p["rule_version_ids"])); cols[2].metric("Frequency",str(p["frequency_minutes"])+" min")
            st.dataframe([{"Kind":n["kind"],"Logical object":n["object_id"],"Pinned version":n["version_id"],"Hash":n["payload_hash"]} for n in snap["dependencies"]],hide_index=True,use_container_width=True)
            release={"pipeline_id":r["object_id"],"pipeline_version_id":v,"snapshot_hash":r["compiled_hash"],"runtime_bundle":snap["runtime_bundle"]}
            st.code(pretty(release),language="json")
            st.download_button("Download deployment manifest",pretty(release),"release-"+v+".json","application/json",disabled=not p["enabled"])
            with st.expander("Complete compiled contract"):
                st.json(snap,expanded=False)
except Exception as e: error(e)
