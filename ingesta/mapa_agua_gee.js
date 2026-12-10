// Mapa de agua estancada para la captura del informe.
// Pegar en https://code.earthengine.google.com y pulsar Run.
var costa = ee.Geometry.Rectangle([-81.1, -3.5, -79.0, -0.8]);
var tierra = ee.FeatureCollection('USDOS/LSIB_SIMPLE/2017')
  .filter(ee.Filter.eq('country_na', 'Ecuador'));  // recorta el mar

var s1 = ee.ImageCollection('COPERNICUS/S1_GRD')
  .filterBounds(costa)
  .filter(ee.Filter.eq('instrumentMode', 'IW'))
  .filter(ee.Filter.listContains('transmitterReceiverPolarisation', 'VH'))
  .select('VH');

// Época lluviosa de El Niño. Cambiar fechas para comparar.
var vh = s1.filterDate('2024-02-20', '2024-03-05').median().focalMedian(50, 'circle', 'meters').clip(costa).clip(tierra);

var pendiente = ee.Terrain.slope(ee.Image('USGS/SRTMGL1_003'));
var permanente = ee.Image('JRC/GSW1_4/GlobalSurfaceWater').select('seasonality').unmask(0).gte(10);
var agua = vh.lt(-22).and(pendiente.lt(5)).and(permanente.not()).selfMask();

Map.centerObject(costa, 8);
Map.addLayer(vh, {min: -28, max: -8}, 'Sentinel-1 VH');
Map.addLayer(permanente.selfMask().clip(costa).clip(tierra), {palette: ['1f4e9c']}, 'Agua permanente');
Map.addLayer(agua, {palette: ['00ffff']}, 'Agua estancada');
