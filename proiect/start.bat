@echo off
echo ========================================
echo  Pornire Semaphore Server (Docker)
echo ========================================
docker-compose up --build -d
if %errorlevel% neq 0 (
    echo EROARE: Docker nu a putut porni serverul!
    pause
    exit /b 1
)
echo.
echo Server pornit! Ruleaza pe portul 9999.
echo Foloseste stop.bat pentru a opri serverul.
echo.
echo Log-uri server (Ctrl+C pentru a iesi din log-uri):
docker-compose logs -f
