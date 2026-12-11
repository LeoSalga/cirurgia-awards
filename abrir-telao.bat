@echo off
rem Opens the awards deck from this PC (so the audio folder works) and keeps a tiny local server running.
cd /d "%~dp0"
start "" cmd /c "timeout /t 2 >nul & start http://localhost:8000/index.html"
echo Telao aberto em http://localhost:8000  (feche esta janela para encerrar)
python -m http.server 8000
