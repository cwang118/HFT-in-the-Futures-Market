/* Simulated 1-minute rows with the variable names used in the regression scripts. */
%let n = 15;

data test;
	retain sequence 0;
	do i = 1 to 30;
		sequence = i - 1;
		VWVolatility = 0.05 + i/1000;
		Volatility   = 0.04 + i/1000;
		output;
	end;
	drop i;
run;

/* As written: `Volatility = . and VWVolatility = .` is one expression, a logical AND. */
data as_written;
	set test;
	if sequence < &n. then Volatility = . and VWVolatility = .;
run;

/* Both variables set to missing during the warm-up. */
data fixed;
	set test;
	if sequence < &n. then do;
		Volatility = .;
		VWVolatility = .;
	end;
run;

proc means data=as_written n nmiss min max;
	title 'as written';
	var Volatility VWVolatility;
run;

proc means data=fixed n nmiss min max;
	title 'with a DO block';
	var Volatility VWVolatility;
run;
