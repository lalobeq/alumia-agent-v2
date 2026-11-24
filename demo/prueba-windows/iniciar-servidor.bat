@echo off
chcp 65001 >nul
REM  Inicia el servidor de prueba, que hace el papel del servidor web de Alumia.
REM
REM  Haz doble clic en este archivo, no en demoserver.exe. Sin la clave de abajo,
REM  demoserver inventa otra, rechaza cada envio del agente, y la pagina de
REM  resultados se queda en cero mientras el agente dice HOLDING.
REM
REM  La clave tiene que ser la misma que api_key en alumia.toml.

set ALUMIA_UPLOAD_API_KEY=prueba-windows

REM  Los nombres de tus puntos de control en Timing & Scoring, en el orden del
REM  recorrido, separados por comas y escritos exactamente igual, con las mismas
REM  mayusculas. Solo deciden las columnas de la pagina de resultados: el agente
REM  guarda y envia todas las pasadas aunque los nombres no coincidan.

set PUNTOS=SALIDA,META

echo.
echo   Servidor de prueba de Alumia
echo.
echo   Resultados:           http://127.0.0.1:8099/
echo   Cortar la conexion:   http://127.0.0.1:8099/control
echo.
echo   NO cierres esta ventana hasta el final de la prueba.
echo   Todo lo que recibe lo guarda en memoria: al cerrarla, se pierde.
echo.

"%~dp0demoserver.exe" -race "Prueba Alumia en Windows" -mats "%PUNTOS%"

REM  Sin pause, un error (puerto ocupado, un nombre mal escrito) cerraria la
REM  ventana y se llevaria el motivo.
pause
