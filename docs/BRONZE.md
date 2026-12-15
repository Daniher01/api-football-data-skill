# Capa Bronze (`raw/`) — Almacenamiento Inmutable

Especificación de la capa **Bronze** del data lake de fútbol. Esta capa conserva las respuestas JSON originales de **API-Football v3** tal como las entrega la API, junto con los metadatos de cosecha, el dataset offline de **Transfermarkt** (`raw/_transfermarkt/`) y el caché local de **ClubElo**, sin transformaciones destructivas ni agregaciones.

---

## 1. Estructura de particionado (`raw/`)

El almacenamiento sigue una jerarquía determinista particionada por temporada, liga y club:

```text
raw/
├── _transfermarkt/
│   ├── players.csv.gz                       # Perfil de jugadores Transfermarkt (CC0, corte julio 2026)
│   └── player_valuations.csv.gz             # Histórico de valoraciones de mercado en EUR (CC0)
└── season=<year>/
    ├── _no_records/
    │   └── <player_id>_stats.json
    └── league=<id>_<slug>/
        ├── players.json                     # Captura consolidada de jugadores por bloque (cuando aplica)
        ├── players_pages/
        │   ├── page_001.json                # Respuestas paginadas de /players por liga-temporada
        │   └── page_002.json
        ├── injuries.json                    # Respuestas de /injuries por bloque liga-temporada
        ├── standings.json                   # Respuestas de /standings por bloque liga-temporada
        ├── manifest.json                    # Metadatos y estado de control del bloque (o _harvest_complete.json)
        └── club=<id>_<slug>/
            ├── team_statistics.json         # Respuesta de /teams/statistics del club en esa liga y temporada
            └── players/
                └── <player_id>_<slug>/
                    ├── stats.json           # Captura individual de /players (consultas bajo demanda)
                    └── injuries.json        # Captura individual de /injuries (consultas bajo demanda)
```

---

## 2. Archivos guardados por bloque

Cada bloque `season=<year>/league=<id>_<slug>/` y sus subcarpetas `club=<id>_<slug>/` conservan los siguientes artefactos:

| Archivo | Endpoint / Origen | Contenido |
| --- | --- | --- |
| `players.json` / `players_pages/page_*.json` / `players/<id>_<slug>/stats.json` | `/players` | Payloads crudos con estadísticas individuales de jugadores por competición y club. |
| `injuries.json` | `/injuries` | Registros crudos de ausencias médicas y sanciones por partido. |
| `standings.json` | `/standings` | Clasificación oficial de la liga o grupos por temporada (posición, puntos, diferencia de goles y partidos disputados). Cosechado mediante `scripts/fetch_standings_harvest.py`. |
| `team_statistics.json` | `/teams/statistics` | Estadísticas colectivas del club en su liga (formaciones, partidos, victorias, goles, porterías a cero y tarjetas). |
| `manifest.json` / `_harvest_complete.json` | Orquestador de cosecha | Metadatos de control del bloque (estado de descarga, páginas obtenidas y trazabilidad de ejecución). |

---

## 3. Enriquecimiento offline de Transfermarkt (`raw/_transfermarkt/`)

El enriquecimiento de perfil y valor de mercado proviene del dataset público **Transfermarkt** (`dcaribou/transfermarkt-datasets`, licencia **CC0**, corte **julio 2026**) y se almacena directamente en Bronze sin consumir cuota de API-Football:

- **Ruta en Bronze**: `raw/_transfermarkt/`
- **Archivos**:
  - `players.csv.gz`: perfil biográfico, sub-posición (`sub_position`), pie preferido (`foot`), fecha de expiración de contrato (`contract_expiration_date`) y valor de mercado más reciente (`market_value_in_eur`).
  - `player_valuations.csv.gz`: serie histórica fechada de valoraciones de mercado en euros (`market_value_in_eur`) por jugador.
- **Descarga automática y uso offline**: si los archivos no existen en disco, el cliente los descarga una sola vez de forma atómica (`.tmp` → `rename`) y todas las ejecuciones posteriores operan 100 % offline desde `raw/_transfermarkt/`.

---

## 4. Caché local de ClubElo

El enriquecimiento de fuerza competitiva (**ClubElo**) no consume cuota de API-Football y mantiene su propio caché local en disco:

- **Ruta por defecto**: `~/.cache/api-football-data/clubelo/` (configurable por CLI).
- **Formato**: archivos CSV fechados por snapshot de temporada (`YYYY-MM-DD.csv`) y respaldo automático (`clubelo-club-rankings.csv`) en caso de indisponibilidad temporal del endpoint principal.
- **Uso offline**: una vez descargado el snapshot de una temporada, las reconstrucciones posteriores de la capa Silver leen directamente desde el disco sin depender de la red.

---

## 5. Regla de inmutabilidad: por qué Bronze nunca se sobrescribe destructivamente

1. **Preservación de cuota de API**: cada request a API-Football v3 consume cuota diaria. Mantener los JSON intactos permite reconstruir Silver y Gold cuantas veces sea necesario en modo completamente offline (`0` requests adicionales).
2. **Trazabilidad y auditoría**: ante cualquier discrepancia en una métrica agregada, siempre existe la fuente original exacta devuelta por el proveedor para verificar el cálculo.
3. **Evolución segura del esquema**: añadir nuevas métricas calculadas, corregir reglas de deduplicación o rediseñar la capa Gold nunca requiere volver a descargar el histórico completo.
4. **Política read-first / never-delete**: los recolectores comprueban primero si el bloque ya existe en disco y solo escriben archivos faltantes o marcadores de actualización explícitos, sin eliminar historial previo.
