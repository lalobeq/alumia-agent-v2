@echo off
REM  Runs the agent in the foreground, as a fallback.
REM
REM  The service is the real deployment and the better thing to show:
REM
REM      alumia-relay-agent.exe service install -config C:\Alumia\alumia.toml
REM      alumia-relay-agent.exe service start
REM
REM  Both of those need an Administrator prompt. If admin rights are refused on
REM  the day, this does everything except prove the service story, and needs no
REM  privileges at all. Ctrl+C stops it.
REM
REM  No API key is set here on purpose: alumia.toml carries it, which is what a
REM  service requires and what keeps one source of truth for the agent.
REM
REM  %~dp0 is the folder this file is in, so the whole folder can be moved.

"%~dp0alumia-relay-agent.exe" run -config "%~dp0alumia.toml"

pause
