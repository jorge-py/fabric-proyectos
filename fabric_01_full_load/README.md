# Observatorio Cripto · Pipeline medallion

Notebooks del caso CoinGecko: top 100 de criptomonedas en USD → Bronze → Silver → Gold en estrella
para Power BI Direct Lake. Siguen un esquema estándar que se puede reutilizar en otros proyectos, grandes o pequeños.

Repo base Original: https://github.com/vicente2121/DATADAYS_DP600.git

## 1. Qué hay en esta carpeta

| Archivo | Para qué sirve |
|---|---|
| `NB01_CoinGecko_Bronze` | Llama a la API, guarda el JSON original y lo carga en `bronze.mercado_raw` |
| `NB02_CoinGecko_Silver` | Tipa, valida y publica la foto actual en `silver.mercado_actual` |
| `NB03_CoinGecko_Gold` | Construye la estrella `gold.*` que lee el modelo semántico |
| `PL_CoinGecko_Medallion.json` | Definición de referencia del pipeline que orquesta todo |
| `README.md` | Este documento |

## 2. Cómo se coordinan las capas (la idea central)

El trabajo se reparte así, que es el patrón estándar en Fabric:

| Responsabilidad | Quién la hace |
|---|---|
| Orden de ejecución, reintentos, alertas | **El pipeline** (Data Pipeline de Fabric) |
| Qué lote se procesa | **El pipeline** genera `batch_id` y se lo pasa como parámetro a las tres notebooks |
| Validaciones de datos | **Cada notebook** (si algo falla, lanza un error y el pipeline se detiene) |
| Historial de ejecuciones | **Tabla Delta `control.log_cargas`** (una fila por capa y lote) |
| Refresco del modelo Power BI | **Actividad del pipeline** *Semantic model refresh* |

```
Pipeline PL_CoinGecko_Medallion
  [Set variable: batch_id]
        │
        ▼
  NB01 Bronze ──OK──► NB02 Silver ──OK──► NB03 Gold ──OK──► Semantic model refresh
      │                   │                   │
      └──────── cada una agrega una fila a control.log_cargas ───────┘
```

Si una notebook falla, las siguientes **no se ejecutan** (dependencia "Succeeded").

## 3. Dónde queda cada cosa en el Lakehouse

**Files** (solo archivos originales, para auditoría y replay):
```
Files/raw/coingecko/markets/fecha=AAAA-MM-DD/batch_id=<lote>/
    markets.json     ← respuesta de la API tal cual llegó
    manifest.json    ← URL, parámetros, hora de extracción, filas, bytes
```

**Tables**:
| Esquema | Tablas | Cómo se escriben |
|---|---|---|
| `bronze` | `mercado_raw` | append (histórico de todos los lotes) |
| `silver` | `mercado_actual`, `rechazos_actuales` | overwrite (foto actual) |
| `gold` | `dim_activo`, `dim_fecha`, `dim_control`, `fact_mercado_actual`, `fact_controles_actuales`, `trazabilidad` | overwrite (foto actual) |
| `gold` | `dim_lote`, `fact_ejecuciones` | MERGE (histórico, sin duplicar lotes) |
| `control` | `log_cargas` | append (una fila por capa y ejecución) |

El modelo semántico `SM01_ObservatorioCripto` lee las tablas `gold.*` en modo Direct Lake.

### La tabla `control.log_cargas`

| Columna | Significado |
|---|---|
| `batch_id` | Lote |
| `capa` | `bronze`, `silver` o `gold` |
| `estado` | `OK` o `BLOQUEADO` (Silver, cuando la calidad no pasa) |
| `inicio_utc`, `fin_utc` | Cuándo empezó y terminó la notebook |
| `filas_entrada`, `filas_salida`, `filas_rechazadas` | Conteos |
| `mensaje` | Texto corto |
| `detalle_json` | Datos extra (en Bronze, el manifiesto completo; en Gold, el resumen de publicación) |

Consultas útiles desde el SQL endpoint:
```sql
-- Últimas ejecuciones
SELECT batch_id, capa, estado, filas_entrada, filas_salida, filas_rechazadas, fin_utc
FROM control.log_cargas ORDER BY fin_utc DESC;

-- Lotes que Silver bloqueó por calidad
SELECT batch_id, filas_rechazadas, detalle_json FROM control.log_cargas
WHERE capa = 'silver' AND estado = 'BLOQUEADO';
```

Los errores técnicos (la API cae, se corta la sesión...) no se registran en la tabla: se consultan en el **Monitor**
de Fabric, que es la herramienta estándar para eso. La tabla registra lo que terminó (`OK`) y los bloqueos de calidad.

## 4. Puesta en marcha paso a paso

1. **Importar** las tres notebooks en el workspace.
2. En cada una, **asociar el Lakehouse** del caso como predeterminado (con esquemas habilitados).
3. En cada una, comprobar que la primera celda de código está marcada como **celda de parámetros**
   (`...` de la celda → *Alternar celda de parámetros*). Debe verse la etiqueta *Parameters*.
4. **Primera prueba a mano:** ejecutar NB01, NB02 y NB03 en ese orden dejando `batch_id = ""`.
   Bronze genera el lote; Silver y Gold toman automáticamente el último lote OK de la capa anterior.
5. **Crear el pipeline** `PL_CoinGecko_Medallion` (ver sección 5).
6. **Programarlo** (botón *Programar* del pipeline), por ejemplo una vez al día.

## 5. Crear el pipeline en Fabric

Lo más fiable es armarlo desde la interfaz (son 5 actividades). El archivo `PL_CoinGecko_Medallion.json`
sirve como referencia para comparar: se puede abrir la vista de código JSON del pipeline (`{}`) y revisar que coincida.
Hay que reemplazar `<ID_WORKSPACE>` y los `<ID_NB0x...>` por los del workspace propio (el ID aparece en la URL de cada notebook).

**Parámetros del pipeline**
- `top_n` (int, 100)
- `replay_path` (string, vacío)

**Variable del pipeline**
- `batch_id` (String)

**Actividades**

1. **Set variable** · "Generar batch_id"
   - Variable: `batch_id`
   - Valor: `@concat(formatDateTime(utcNow(), 'yyyyMMddTHHmmssZ'), '_', substring(replace(pipeline().RunId, '-', ''), 0, 8))`
   - Se genera **una sola vez** aquí. Si se usara `utcNow()` en cada notebook, cada una tendría un valor distinto.

2. **Notebook** · "NB01 Bronze" (al terminar OK la anterior)
   - Notebook: `NB01_CoinGecko_Bronze`
   - Parámetros base: `batch_id` = `@variables('batch_id')`, `top_n` = `@pipeline().parameters.top_n`, `replay_path` = `@pipeline().parameters.replay_path`
   - Reintentos: **1** (Bronze es idempotente: si reintenta el mismo lote, borra lo suyo y lo vuelve a cargar).

3. **Notebook** · "NB02 Silver" (al terminar OK Bronze)
   - Parámetro base: `batch_id` = `@variables('batch_id')`
   - Reintentos: 0 (si falla por calidad, reintentar no arregla los datos).

4. **Notebook** · "NB03 Gold" (al terminar OK Silver)
   - Parámetro base: `batch_id` = `@variables('batch_id')`

5. **Semantic model refresh** · "Refrescar modelo" (al terminar OK Gold)
   - Conexión: se crea con la cuenta de quien ejecuta el pipeline.
   - Workspace: el del caso. Modelo semántico: `SM01_ObservatorioCripto`.
   - Esperar a que termine: **sí**.
   - Así el refresco no necesita código ni tokens dentro de las notebooks.

6. *(Opcional)* **Office 365 Outlook** · "Avisar fallo", conectada con la flecha roja (*On fail*) desde las actividades
   que se quieran vigilar. En el cuerpo se puede usar `@variables('batch_id')` y `@pipeline().RunId`.

> Nota Direct Lake: si en el modelo semántico está activada la opción de mantener los datos actualizados
> automáticamente, Power BI detecta las tablas nuevas solo. Aun así se mantiene la actividad de refresco para que
> el pipeline confirme que el modelo terminó de actualizarse después de Gold.

## 6. Ejecutar un *replay*

Para reprocesar un archivo guardado sin llamar a la API: ejecutar el pipeline con el parámetro
`replay_path = Files/raw/coingecko/markets/fecha=.../batch_id=.../markets.json`.
Se crea un lote nuevo (con su propio `batch_id`) que conserva la hora de extracción original y queda marcado como `REPLAY_REAL`.

## 7. Cómo escala este esquema

**Proyecto más pequeño:** se pueden juntar las tres capas en una notebook, manteniendo las mismas ideas:
guardar el original, parámetro `batch_id`, columnas de auditoría, validar antes de publicar.

**Proyecto más grande:**
- `registrar_log` y las funciones comunes pasan a una notebook de utilidades (`%run`) o a una librería del *Environment*.
- El pipeline pasa a ser **dirigido por metadatos**: una tabla de configuración con fuentes/tablas y un *ForEach* que ejecuta las mismas notebooks para cada una.
- Bronze se particiona por fecha si crece mucho, y Silver/Gold pasan de `overwrite` a cargas incrementales con `MERGE`.
- Se separan entornos (desarrollo/producción) con *Deployment pipelines* y Git.
- Las reglas de calidad pueden vivir en una tabla de configuración en vez de en el código.

## 8. Mejoras posibles (no necesarias para el caso)

- En `bronze.mercado_raw` las horas se guardan como texto tal como llegan; podrían guardarse como `timestamp`.
