import pandas as pd
import time
import os
import pyarrow.parquet as pq
import pyarrow as pa

def genera_data():
    file_name = 'data.parquet'
    total_records = 10_000_000
    chunk_size = 2_000_000 #procesamos por bloques para nosaturar la ram

    start_time = time.time()

    print('-----Iniciando generacion parquet-----')
    writer = None
    #usamos un bucle para generar los datos en bloques
    #Pero en python podemos mas rapido una lista que un registro por registro
    try:
        for i in range(0, total_records, chunk_size):
            end_range = min(i + chunk_size, total_records)
            
            # 1. Generar el bloque de datos
            data = {
                "id": range(i + 1, end_range + 1),
                "name": [f"User{j}" for j in range(i + 1, end_range + 1)],
                "email": [f"user_{j}@example.com" for j in range(i + 1, end_range + 1)],
                "active": [j % 2 == 0 for j in range(i + 1, end_range + 1)],
                "created_at": [int(time.time()) for _ in range(i + 1, end_range + 1)]
            }
            
            df = pd.DataFrame(data)
            table = pa.Table.from_pandas(df)

            # 2. Inicializar el escritor en el primer bloque
            if writer is None:
                writer = pq.ParquetWriter(file_name, table.schema, compression='snappy')
            
            # 3. Escribir el bloque actual (Row Group)
            writer.write_table(table)

            if end_range % 2_000_000 == 0:
                print(f"Progreso: {end_range // 1_000_000} millones...")

    finally:
        # 4. Es CRUCIAL cerrar el escritor para guardar los metadatos finales
        if writer:
            writer.close()

    # Resumen
    end_time = time.time()
    file_size_mb = os.path.getsize(file_name) / (1024 * 1024)

    print("\n--- Resumen de Generación Parquet ---")
    print(f"Total registros: {total_records}")
    print(f"Peso final:      {file_size_mb:.2f} MB")
    print(f"Tiempo total:    {end_time - start_time:.2f} segundos")




    
