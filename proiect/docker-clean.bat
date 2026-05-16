@echo off
echo ========================================
echo  Curatare completa Docker
echo ========================================
echo.

echo [1/4] Oprire containere...
docker-compose down --volumes --remove-orphans 2>nul

echo [2/4] Stergere imagine semaphore_server...
docker rmi semaphore_project-semaphore-server 2>nul
docker rmi semaphore-server 2>nul

echo [3/4] Stergere containere oprite...
docker container prune -f

echo [4/4] Stergere imagini neutilizate...
docker image prune -f

echo.
echo ✅ Curatare completa!
echo Ruleaza start.bat pentru a reporni serverul.
pause
