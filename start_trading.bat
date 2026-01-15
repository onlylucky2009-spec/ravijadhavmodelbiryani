@echo off
echo Checking Memurai Service...
net start Memurai >nul 2>&1

echo Setting Environment Variables...
:: Set the Redis URL for the local Memurai instance
set REDIS_URL=redis://127.0.0.1:6379

echo Starting ClickTrade FastAPI...
cd /d "C:\Users\Administrator\merijindagibangai"
:: If venv doesn't exist, create it using 'py'
if not exist "venv\" (
    echo Creating virtual environment...
    py -m venv venv
    call venv\Scripts\activate
    echo Installing Windows-compatible dependencies...
    pip install dhanhq fastapi uvicorn[standard] pytz redis hiredis jinja2 python-multipart twisted certifi orjson
) else (
    call venv\Scripts\activate
)

:: Run uvicorn
uvicorn main:app --reload
pause