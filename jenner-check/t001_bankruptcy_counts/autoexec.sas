options obs=100; /* cap input rows for the captured run */
/* sample stand-in for the course's bankruptcy table */
libname project ".";
data project.data;
  length COMPANY_FKEY 8 LOC_STATE_COUNTRY $3 SIC_CODE_FKEY $4 SIC_CODE_DESCRIP $30 LOC_STATE $2 BEST_EDGAR_TICKER $6;
  format BANK_BEGIN_DATE date9.;
  input COMPANY_FKEY BANK_BEGIN_DATE :date9. LOC_STATE_COUNTRY $ SIC_CODE_FKEY $ LOC_STATE $ BEST_EDGAR_TICKER $ SIC_CODE_DESCRIP & $30.;
  datalines;
101 15JAN2017 USA 1311 TX AAA  Crude Petroleum
102 20MAR2017 USA 1381 TX BBB  Drilling Oil Wells
103 02JUN2017 USA 7372 CA CCC  Prepackaged Software
104 11NOV2018 USA 7372 CA DDD  Prepackaged Software
105 05FEB2018 USA 5812 NY EEE  Eating Places
106 19AUG2018 USA 5812 NY FFF  Eating Places
107 07MAY2019 USA 1311 TX GGG  Crude Petroleum
108 30SEP2019 CAN 1311 AB HHH  Crude Petroleum
109 12MAR2020 USA 5411 FL III  Grocery Stores
110 28APR2020 USA 5411 FL JJJ  Grocery Stores
111 03JUL2020 USA 7372 CA KKK  Prepackaged Software
112 14DEC2021 USA 2834 NJ LLL  Pharmaceutical Preps
113 22FEB2022 USA 2834 NJ MMM  Pharmaceutical Preps
114 09OCT2022 USA 7372 WA NNN  Prepackaged Software
115 17JAN2023 USA 1311 TX OOO  Crude Petroleum
;
run;
