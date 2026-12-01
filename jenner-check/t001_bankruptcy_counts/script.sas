/*1 Download the data*/

/*Create a library */
libname project ".";

/* Part 1*/
proc contents data=project.data;
run;

proc print data=project.data;
run;

data data;
set project.data;
run;

/*Calculate the total bankruptcy count for each year 2017-2023*/
proc sql;
select YEAR(BANK_BEGIN_DATE) as YEAR_bankrupted, 
       count(COMPANY_FKEY) as bankruptcy_count_year
from data
where LOC_STATE_COUNTRY='USA'
group by calculated YEAR_bankrupted;
quit;

/*Calculate the bankruptcy count for each SIC each year 2017-2023*/
proc sql;
create table SIC_rank as
select substr(SIC_CODE_FKEY,1,3) as SIC, 
       YEAR(BANK_BEGIN_DATE) as YEAR_bankrupted, 
       count(COMPANY_FKEY) as bankruptcy_count_year,
       SIC_CODE_DESCRIP
from data
where LOC_STATE_COUNTRY='USA'
group by calculated SIC, calculated YEAR_bankrupted
order by calculated YEAR_bankrupted, bankruptcy_count_year desc;
quit;

/*Print only the most bankrupcy observations for every year*/
data SIC;
set SIC_rank;
by YEAR_bankrupted;
if first.YEAR_bankrupted;
run;

proc print data=SIC;
run;

/*Calculate the bankruptcy count for each State each year 2017-2023*/
proc sql;
select LOC_STATE as State, 
       YEAR(BANK_BEGIN_DATE) as YEAR_bankrupted, 
       count(COMPANY_FKEY) as bankruptcy_count_state
from data
where LOC_STATE_COUNTRY='USA'
group by State, calculated YEAR_bankrupted
order by calculated YEAR_bankrupted, bankruptcy_count_state desc;
quit;

/*Join the two tables*/
/*Create year_bank tabke*/
proc sql;
create table year_bank as
select YEAR(BANK_BEGIN_DATE) as YEAR_bankrupted, 
       count(COMPANY_FKEY) as bankruptcy_count_year
from data
where LOC_STATE_COUNTRY='USA'
group by calculated YEAR_bankrupted;
quit;

/*Create state_bank table*/
proc sql;
create table state_bank as
select LOC_STATE as State, YEAR(BANK_BEGIN_DATE) as YEAR_bankrupted, 
       count(COMPANY_FKEY) as bankruptcy_count_state
from data
where LOC_STATE_COUNTRY='USA'
group by State, calculated YEAR_bankrupted
order by calculated YEAR_bankrupted, bankruptcy_count_state desc;
quit;

/*Join*/
proc sql;
create table state as
select s.State, y.YEAR_bankrupted, s.bankruptcy_count_state, y.bankruptcy_count_year, 
       s.bankruptcy_count_state/y.bankruptcy_count_year as bankruptcy_pct format=PERCENT8.2
from year_bank y
full join state_bank s
on y.YEAR_bankrupted=s.YEAR_bankrupted;
quit;

/*Print only the most bankrupcy observations for every year*/
data State_rank;
set State;
by YEAR_bankrupted;
if first.YEAR_bankrupted;
run;

proc print data=State_rank;
run;
