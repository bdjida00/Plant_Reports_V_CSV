@echo off
pip install -r requirements.txt
python -m PyInstaller report_generator.spec --noconfirm
echo.
echo Build complete. Output: dist\report_generator.exe
pause
