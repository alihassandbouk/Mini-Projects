FROM python:3.9-slim

WORKDIR /app

COPY main.py requirments.txt ./

RUN pip install -r requirments.txt

CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8000"]



