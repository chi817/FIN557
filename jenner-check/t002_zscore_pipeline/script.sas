libname project ".";

/*Part 3*/
proc contents data=project.data2;
run;

proc print data=project.data2 (obs=20);
run;

data data2;
set project.data2;
run;

/* Join data and data2 as merge*/
proc sql;
create table merge as
select *, YEAR(d.BANK_BEGIN_DATE) as YEAR_bankrupted
from data d left join
     data2 d2
on d.BEST_EDGAR_TICKER=d2.TIC
where d2.TIC is not null and 
      d.BEST_EDGAR_TICKER is not null;
quit;

proc print data=merge;
run;


/* Import data3*/
proc contents data=project.data3;
run;

data data3;
set project.data3;
run;

/* Create market table to calculate market_value*/
proc sql;
create table market as
select YEAR(DATE) as YEAR, COMNAM, TICKER,
       mean(PRC) as average_stock_price,
       mean(SHROUT) as average_shrout,
       mean(PRC)* mean(SHROUT) as market_value
from data3
where COMNAM is not null and
      TICKER is not null and 
      PRC is not null and 
      SHROUT is not null
group by TICKER, YEAR;
quit;

/* Remove duplicate rows*/
proc sort data=market out=market2 nodupkey;
by _all_;
run;

proc print data=market2 (obs=50);
run;

/* Join merge and market table as merge2*/
proc sql;
create table merge2 as
select m.YEAR_bankrupted, m2.*, 
       m.EBIT, m.AT,
       m.SALE, m.LT, 
       m.WCAP, m.RE
from market2 m2 left join
     merge m
     on m2.YEAR=m.FYEAR and
     m2.TICKER=m.TIC
where m.FYEAR is not null and
      m.TIC is not null and
      m.EBIT is not null and
      m.AT is not null and
      m.SALE is not null and
      m.LT is not null and
      m.WCAP is not null and
      m.RE is not null;
quit;

proc print data=merge2 (obs=50);
run;


/* Create Variables for Z-score */ 
proc sql; 
create table zscore as 
select *, 
       EBIT/AT as A, 
       SALE/AT as B, 
       market_value/LT/1000 as C,
       WCAP/LT as D,
       RE/AT as E
from merge2;
quit;

/* Calculate the Z-score for each company that got bankrupted*/
proc sql;
create table zscore2 as 
select YEAR, TICKER, YEAR_bankrupted, COMNAM, A, B, C, D, E, 
       3.3*A+0.99*B+0.6*C+1.2*D+1.4*E as z_score,
       3.3*A+0.99*B+0.6*C+1.2*D+1.4*E as z_score_category
from zscore
order by TICKER, YEAR;
quit;

/* format Z-score with according Interpretation */ 
proc format;
    value zscorefmt  low-<1.8   = 'Probability of Financial distress is very high'
                     1.8-<2.7   = 'Good chances of going bankrupt within 2 years'
				     2.7-<2.99  = 'On Alert'
                     3-high     = 'Safe';
run;

proc print data=zscore2;
    var YEAR TICKER YEAR_bankrupted COMNAM z_score z_score_category;
    format  z_score_category zscorefmt.;
run;

proc sql;
create table zscore3 as
select YEAR, TICKER, YEAR_bankrupted, COMNAM, z_score, 
       z_score_category format zscorefmt.
from zscore2
group by TICKER
having YEAR=YEAR_bankrupted;
quit;

proc print data=zscore3;
run;

data zscore4;
	set zscore3;
	drop z_score_category;
run;

proc print data=zscore4;
run;

data high_Risk on_alert safe;
	set zscore4;
	length z_score_category $50;
	if z_score <1.8  then do;
	z_score_category = 'Probability of Financial distress is very high';
		output high_Risk;
	end;
	else if z_score <2.99  then do;
	z_score_category = 'On Alert';
		 output on_alert;
	end;
    else do;
    z_score_category = 'safe';
		 output safe;
	end;
run;

proc print data=high_Risk;
run;

proc print data=on_alert;
run;

proc print data=safe;
run;






