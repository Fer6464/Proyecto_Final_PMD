import json
from django.conf import settings
from django.http import HttpResponse, JsonResponse
from django.shortcuts import render
from .services import obtener_datos_dashboard


def dashboard(request):
    enfermedad = request.GET.get("enfermedad", "dengue")
    datos_iniciales = obtener_datos_dashboard(enfermedad=enfermedad)
    return render(
        request,
        "risk/dashboard.html",
        {
            "datos_iniciales_json": json.dumps(datos_iniciales, ensure_ascii=False),
            "enfermedad": datos_iniciales["enfermedad"],
            "carto_api_key": settings.CARTO_API_KEY,
            "carto_style": settings.CARTO_STYLE,
        },
    )


def api_datos(request):
    enfermedad = request.GET.get("enfermedad", "dengue")
    provincia = request.GET.get("provincia", "ALL")
    semana = request.GET.get("semana", "")
    datos = obtener_datos_dashboard(
        enfermedad=enfermedad,
        provincia_cod=provincia,
        semana_sel=semana,
    )
    return JsonResponse(datos)


def api_geojson(request):
    ruta = settings.GEOJSON_PATH
    if not ruta.exists():
        return JsonResponse({"error": f"No se encontró el GeoJSON en {ruta}"}, status=404)
    return HttpResponse(ruta.read_text(encoding="utf-8"), content_type="application/geo+json")