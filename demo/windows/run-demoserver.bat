@echo off
REM  Starts the stand-in web server for a demonstration.
REM
REM  Double-click this rather than demoserver.exe. The .exe on its own starts
REM  perfectly well and then quietly ruins the demo: with no ALUMIA_UPLOAD_API_KEY
REM  in the environment it invents a random one, every upload from the agent comes
REM  back 401, and the results page sits at zero passings while the agent says
REM  HOLDING. Nothing is lost, and nothing is shown either.
REM
REM  The key below must match api_key in alumia.toml. Two places, one literal;
REM  they are separate because a Windows service cannot read this variable and
REM  demoserver has no configuration file to put it in.

set ALUMIA_UPLOAD_API_KEY=demo

REM  -open is permission to leave loopback, not an address. Without it the page
REM  is reachable only from this laptop, and the presenter control at /control
REM  cannot be opened on a phone.
REM
REM  %~dp0 is the folder this file is in, so the whole folder can be moved.

"%~dp0demoserver.exe" -open -addr 0.0.0.0:8099 -race "Alumia Race Test" -gun 13:11:00

REM  Without pause, a failure -- port already in use, a typo in a flag -- closes
REM  this window and takes the reason with it.
pause
