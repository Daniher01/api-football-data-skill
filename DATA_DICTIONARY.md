# Diccionario de Datos y Arquitectura Medallion — `api-football-data`

La documentación del data lake está organizada en tres capas siguiendo el patrón **Medallion** (Bronze → Silver → Gold):

| Capa | Ruta en el Data Lake | Rol | Documentación |
| --- | --- | --- | --- |
| **Bronze** | `raw/` | Respuestas JSON inmutables de API-Football v3, metadatos de cosecha, dataset offline de Transfermarkt (`_transfermarkt/`) y caché local de ClubElo. | [docs/BRONZE.md](docs/BRONZE.md) |
| **Silver** | `silver/player_season_club.csv` | Dataset factual consolidado a nivel `jugador-club-temporada` (**100 columnas** puras, sin inversiones ni Z-scores). | [docs/SILVER.md](docs/SILVER.md) |
| **Gold** | `gold/` | Capa analítica derivada sobre Silver: métricas negativas invertidas (`_inv_`), doble Z-score (por liga y global) y similitud de arquetipos. | [docs/GOLD.md](docs/GOLD.md) |

Para consultar las reglas de agregación y unificación de la capa Silver en lenguaje sencillo, véase también [TECHNICAL_METHODOLOGY.md](TECHNICAL_METHODOLOGY.md).
