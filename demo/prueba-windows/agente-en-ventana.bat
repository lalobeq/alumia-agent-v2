@echo off
REM  Solo si NO puedes instalar el servicio, por falta de permisos de
REM  administrador. Hace lo mismo que el servicio, pero en esta ventana.
REM
REM  No cierres la ventana durante la prueba. Ctrl+C detiene el agente.
REM
REM  %~dp0 es la carpeta donde esta este archivo, asi que la carpeta puede
REM  estar en cualquier sitio.

"%~dp0alumia-relay-agent.exe" run -config "%~dp0alumia.toml"

pause
