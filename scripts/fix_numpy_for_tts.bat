@echo off
REM Fix for TTS-Audio-Suite voice cloning: numba needs NumPy 2.4 or lower (ComfyUI update on 12 Nov installed 2.5.4).
REM Stop ComfyUI first (/stop_service in the manager bot), then run this, then /start_service.
set PY=D:\StabilityMatrix-win-x64\Data\Packages\ComfyUI\venv\Scripts\python.exe
"%PY%" -m pip install "numpy>=2.4,<2.5"
"%PY%" -c "import numpy, numba; print(\"numpy\", numpy.__version__, \"numba\", numba.__version__, \"OK\")"
echo.
echo To undo: "%PY%" -m pip install numpy==2.5.4
pause
