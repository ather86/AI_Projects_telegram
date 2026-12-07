@echo off
echo Starting ComfyUI...
cd /d D:\StabilityMatrix-win-x64\Data\Packages\ComfyUI

if exist run_comfy.bat (
	start "" run_comfy.bat
) else if exist run_nvidia_gpu.bat (
	start "" run_nvidia_gpu.bat
) else if exist .ci\windows_nvidia_base_files\run_nvidia_gpu.bat (
	start "" .ci\windows_nvidia_base_files\run_nvidia_gpu.bat
) else (
	echo ERROR: No compatible ComfyUI launcher found.
	echo Checked: run_comfy.bat, run_nvidia_gpu.bat, .ci\windows_nvidia_base_files\run_nvidia_gpu.bat
	exit /b 1
)

echo ComfyUI started.
