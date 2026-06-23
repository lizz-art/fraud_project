import pandas as pd
import time
import os
import uuid
import shutil

# Настройка путей (внутри Docker)
INPUT_FILE = '/home/jovyan/work/data/creditcard.csv'
STREAM_DIR = '/home/jovyan/work/data/stream_input/'

# 1. Подготовка папки для потока
if os.path.exists(STREAM_DIR):
    shutil.rmtree(STREAM_DIR) # Удаляем старую папку, если была
os.makedirs(STREAM_DIR, exist_ok=True)

print(f"Загрузка исторических данных из {INPUT_FILE}...")
# Перемешиваем данные, чтобы фрод появлялся случайным образом
df = pd.read_csv(INPUT_FILE).sample(frac=1, random_state=42)

CHUNK_SIZE = 20 # По 20 транзакций за "тик"
print(f"🚀 Имитация потока запущена! Файлы сохраняются в: {STREAM_DIR}")

# 2. Бесконечная генерация потока
for i in range(0, len(df), CHUNK_SIZE):
    chunk = df.iloc[i:i+CHUNK_SIZE].copy()
    
    # Генерируем уникальный ID транзакции
    chunk['transaction_id'] = [str(uuid.uuid4()) for _ in range(len(chunk))]

    # 1. Сначала сохраняем во временный невидимый для Spark файл
    temp_filename = os.path.join(STREAM_DIR, f"_temp_batch_{i}.csv")
    chunk.to_csv(temp_filename, index=False)

    # 2. Мгновенно переименовываем его в "боевой" файл
    final_filename = os.path.join(STREAM_DIR, f"batch_{i}.csv")
    os.rename(temp_filename, final_filename)

    print(f"[{time.strftime('%X')}] Отправлено транзакций: {len(chunk)} -> {final_filename}")
    time.sleep(2)