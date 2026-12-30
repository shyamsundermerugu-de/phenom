-- PHENOM PROJECT - EMPLOYEE REPORTING QUERIES

-- 1. Total Employees
SELECT COUNT(*) AS total_employees
FROM public.employees;

-- 2. Total Salary
SELECT SUM(salary) AS total_salary
FROM public.employees;

-- 3. Average Salary
SELECT AVG(salary) AS average_salary
FROM public.employees;

-- 4. Employee Count by Department
SELECT department, COUNT(*) AS employee_count
FROM public.employees
GROUP BY department;

-- 5. Highest Salary
SELECT MAX(salary) AS highest_salary
FROM public.employees;

-- 6. Employees Sorted by Salary
SELECT name, department, salary
FROM public.employees
ORDER BY salary DESC;