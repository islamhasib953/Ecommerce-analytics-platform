FROM python:3.9-slim

WORKDIR /app

# نسخ ملف requirements وتسطيبه الأول (عشان الكاشينج)
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# نسخ باقي ملفات الكود
COPY . .

EXPOSE 8501

CMD ["streamlit", "run", "app.py", "--server.address=0.0.0.0"]