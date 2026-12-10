"""Reproduce el histórico en Kafka como si llegara en tiempo real, una semana cada --pausa segundos.

    python productor.py                       # casos-reportados y clima, desde 2020
    python productor.py --desde 2025 --pausa 5
    python productor.py --simular             # imprime los mensajes sin necesitar Kafka

Cada mensaje es una fila del CSV en JSON, con clave = provincia_cod.
"""
import argparse
import json
import time

from comun import DATOS, leer_csv

TOPICOS = {"casos-reportados": "casos.csv", "clima": "clima.csv"}
ENTEROS = {"anio", "semana_epi", "casos", "casos_acumulados", "estimado"}
DECIMALES = {"lluvia_mm", "temp_media", "humedad"}


def convertir(fila):
    salida = {}
    for k, v in fila.items():
        if v == "":
            salida[k] = None
        elif k in ENTEROS:
            salida[k] = int(v)
        elif k in DECIMALES:
            salida[k] = float(v)
        else:
            salida[k] = v
    return salida


def por_semana(desde):
    """[((anio, semana), [(topico, mensaje), ...]), ...] en orden cronológico."""
    semanas = {}
    for topico, archivo in TOPICOS.items():
        for fila in leer_csv(DATOS / archivo):
            m = convertir(fila)
            if m["anio"] >= desde:
                semanas.setdefault((m["anio"], m["semana_epi"]), []).append((topico, m))
    return sorted(semanas.items())


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--servidor", default="localhost:9092")
    ap.add_argument("--desde", type=int, default=2020)
    ap.add_argument("--pausa", type=float, default=2.0)
    ap.add_argument("--simular", action="store_true")
    args = ap.parse_args()

    productor = None
    if not args.simular:
        from kafka import KafkaProducer
        productor = KafkaProducer(bootstrap_servers=args.servidor,
                                  key_serializer=str.encode,
                                  value_serializer=lambda m: json.dumps(m).encode())

    for (anio, semana), mensajes in por_semana(args.desde):
        for topico, m in mensajes:
            if productor:
                productor.send(topico, key=m["provincia_cod"], value=m)
            else:
                print(topico, json.dumps(m, ensure_ascii=False))
        if productor:
            productor.flush()
        print(f"SE {semana:02d}/{anio}: {len(mensajes)} mensajes", flush=True)
        time.sleep(args.pausa)


if __name__ == "__main__":
    main()
