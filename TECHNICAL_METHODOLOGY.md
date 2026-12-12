# Metodología Técnica — `api-football-data`

Documento de referencia metodológica y de ingeniería de datos para el pipeline **Bronze → Gold** de `api-football-data`, orientado a generar una única tabla analítica maestra (`data_lake/gold/player_season_club.csv`) de **96 columnas** con granularidad `jugador-club-temporada`.

---

## 1. Arquitectura Bronze → Gold

El pipeline sigue una arquitectura de dos capas desacopladas que separa estrictamente la **ingesta contra red** de la **transformación analítica**:

```mermaid
flowchart LR
    API["API-Football v3\n(/players, /injuries, /teams/statistics)"] -->|fetch_league_harvest.py\nfetch_player_history.py| BRONZE["Capa Bronze (Inmutable)\ndata_lake/raw/\nseason=YYYY/league=ID_slug/..."]
    BRONZE -->|build_gold_lake.py\n100 % offline| GOLD["Capa Gold (Tabla Maestra)\ndata_lake/gold/player_season_club.csv\n(96 columnas)"]
    ELO["ClubElo Cache Local\n(offline=True)"] --> GOLD
```

### 1.1 Por qué los JSON crudos viven inmutables en `raw/`

La capa **Bronze** (`data_lake/raw/`) almacena las respuestas JSON originales de API-Football v3 bajo un particionado jerárquico determinista:

- `season=<YYYY>/league=<league_id>_<league_slug>/players_pages/page_<NNN>.json` (cosecha masiva por competición).
- `season=<YYYY>/league=<league_id>_<league_slug>/injuries.json` (bajas y sanciones por competición).
- `season=<YYYY>/league=<league_id>_<league_slug>/club=<team_id>_<club_slug>/team_statistics.json` (contexto colectivo del club).
- `season=<YYYY>/league=<league_id>_<league_slug>/club=<team_id>_<club_slug>/players/<player_id>_<player_slug>/stats.json` (extracciones puntuales por jugador).

Este diseño aporta cuatro garantías operativas:

1. **Protección de cuota**: el patrón *read-first / write-once* garantiza que una temporada ya descargada no vuelve a consumir peticiones de API-Football salvo refresco explícito (`--refresh`).
2. **Idempotencia y reanudación atómica**: cada archivo se escribe mediante archivo temporal hermano (`.tmp`) seguido de `os.replace`, evitando JSON corruptos ante interrupciones o cortes por *circuit breaker*.
3. **Auditabilidad total**: ante cualquier duda sobre una métrica agregada, el payload crudo original permanece intacto en disco para inspección.
4. **Evolución del esquema sin costo de API**: si se añaden nuevas variables derivadas o se ajusta una fórmula, la capa Gold se regenera por completo desde Bronze con **0 peticiones de red**.

### 1.2 Consolidación 100 % offline en `gold/player_season_club.csv`

El script `scripts/build_gold_lake.py` recorre la capa Bronze de forma completamente offline, deduplica registros repetidos entre páginas masivas y extracciones individuales por la tupla `(player_id, season, team_id, league_id)`, enriquece con lesiones, estadísticas del club y caché local de ClubElo, y escribe atómicamente el archivo maestro único `data_lake/gold/player_season_club.csv`.

---

## 2. Clave primaria y granularidad

La tabla maestra tiene granularidad estricta **`1 fila = 1 jugador × 1 club × 1 temporada`**, identificada por la clave primaria determinista:

$$\text{record\_id\_identity} = \texttt{"\{player\_id\}\_\{team\_id\}\_\{season\}"}$$

### 2.1 Combinación de competiciones oficiales del mismo club-temporada

Cuando un futbolista disputa varias competiciones oficiales con el mismo club en una misma temporada (por ejemplo, liga doméstica + UEFA Champions League o CONMEBOL Libertadores), los registros atómicos a nivel de competición se consolidan en una única fila:

- **Volúmenes contables** (minutos, goles, asistencias, tiros, pases, acciones defensivas, tarjetas): se suman directamente.
- **Competiciones excluidas**: se descartan automáticamente los partidos amistosos (*Friendlies*) y, por defecto, las competiciones de selecciones nacionales (*World Cup*, *Copa América*, *Euro*, *Nations League*, clasificatorias), preservando exclusivamente competiciones oficiales de club.
- **Conteo de competiciones**: `competitions_count_identity` registra el número de competiciones oficiales distintas agregadas en esa fila.
- **Liga principal**: `primary_league_identity` identifica la competición en la que el jugador acumuló la mayor cantidad de minutos (desempate por apariciones).

### 2.2 Manejo de traspasos en mitad de temporada

Si un jugador cambia de club durante el mercado de invierno o mitad de temporada (por ejemplo, disputa la primera mitad de `2024` con el club $A$ y la segunda mitad con el club $B$), el agregador agrupa por `(player_id, season, team_id)` y genera **dos filas independientes**:

- `{player_id}_{team_A}_2024`
- `{player_id}_{team_B}_2024`

De este modo no se mezclan entornos tácticos, formaciones, cuotas de equipo ni ratings Elo de clubes distintos en un mismo registro.

---

## 3. Fórmulas matemáticas y decisiones de ingeniería de variables

Todas las columnas respetan el contrato de `DATA_DICTIONARY.md` (96 columnas exactas) y las convenciones descritas a continuación.

### 3.1 Rating ponderado por minutos (`rating_weighted_participation`)

Para consolidar la calificación de API-Football entre distintas competiciones de un mismo club y temporada, se utiliza una media ponderada por minutos reales jugados sobre el conjunto $C^{+}$ de competiciones donde $\text{rating}_i \neq \text{null}$ y $\text{minutes}_i > 0$:

$$\text{rating\_weighted\_participation} = \frac{\sum_{i \in C^{+}} \text{rating}_i \cdot \text{minutes}_i}{\sum_{i \in C^{+}} \text{minutes}_i}$$

Si $\sum_{i \in C^{+}} \text{minutes}_i = 0$, el valor resulta en `null`.

**Por qué no usar promedio simple**: un promedio aritmético no ponderado entre competiciones otorgaría el mismo peso a una copa en la que el jugador disputó 15 minutos que a una liga de 3.000 minutos, distorsionando severamente su rendimiento real.

### 3.2 Recálculo de porcentajes y tasas (`_pct_`) desde totales acumulados

Todos los porcentajes y ratios de efectividad se recalculan siempre a partir de los numeradores y denominadores agregados de la temporada, nunca promediando porcentajes precalculados por competición (lo cual incurriría en sesgo de agregación / paradoja de Simpson):

$$\text{pct} = \begin{cases} \dfrac{\sum_i \text{num}_i}{\sum_i \text{den}_i} \times 100 & \text{si } \sum_i \text{den}_i > 0 \\ \text{null} & \text{si } \sum_i \text{den}_i = 0 \end{cases}$$

Aplica a:
- `lineup_rate_pct_participation` = $(\text{lineups} / \text{appearances}) \times 100$
- `shot_accuracy_pct_offensive` = $(\text{shots\_on} / \text{shots\_total}) \times 100$
- `goals_per_shot_offensive` = $\text{goals} / \text{shots\_total}$
- `dribble_success_pct_offensive` = $(\text{dribbles\_success} / \text{dribbles\_attempts}) \times 100$
- `duels_won_pct_defensive` = $(\text{duels\_won} / \text{duels\_total}) \times 100$

### 3.3 Normalización por 90 minutos (`_p90_`)

Cada métrica de volumen contable se normaliza a una tasa equivalente por partido completo de 90 minutos:

$$\text{metric\_p90} = \begin{cases} \dfrac{\text{metric}}{\text{minutes\_participation}} \times 90 & \text{si } \text{minutes\_participation} > 0 \\ \text{null} & \text{si } \text{minutes\_participation} = 0 \end{cases}$$

El redondeo estándar es a 3 decimales. Cuando un jugador figura en convocatoria (`bench > 0`) pero acumula `minutes_participation == 0`, todas las columnas `_p90_` devuelven `null` (celda vacía en el CSV) para evitar divisiones por cero o tasas artificiales.

### 3.4 Lesiones, sanciones, episodios de baja y disponibilidad (`_availability`)

Los registros de `/injuries` se indexan por `(player_id, season)` y se deduplican por `(player_id, fixture_id)` entre competiciones para impedir conteos dobles del mismo partido. Cada registro se clasifica en dos categorías mutuamente excluyentes según palabras clave en `reason` y `type`:

- **Sanciones / decisiones disciplinarias** (`suspension_fixtures_missed_availability`): motivos asociados a tarjetas, suspensiones, sanciones disciplinarias o decisión técnica (`suspended`, `red card`, `yellow cards`, `disciplinary`, `ban`, `coach's decision`, etc.).
- **Lesiones reales** (`injury_fixtures_missed_availability`): el resto de las bajas médicas.

Para estimar el número de episodios distintos de lesión (`injury_episodes_availability`), se ordenan las fechas únicas $d_1 < d_2 < \dots < d_k$ de los partidos perdidos por lesión y se abre un nuevo episodio cada vez que la brecha temporal supera los 14 días:

$$\text{injury\_episodes} = 1 + \sum_{j=2}^{k} \mathbb{I}\!\left((d_j - d_{j-1}) > 14\ \text{días}\right)$$

Si `injury_fixtures_missed == 0`, entonces `injury_episodes = 0`. Finalmente, la tasa de disponibilidad efectiva mide la proporción de partidos disputados frente al total de partidos disputados más partidos perdidos por baja médica o sanción:

$$\text{availability\_rate\_pct\_availability} = \frac{\text{appearances}}{\text{appearances} + \text{injury\_missed} + \text{suspension\_missed}} \times 100$$

### 3.5 Contexto del club (`_club_context`) y cuotas relativas (`_club_share`)

El endpoint `/teams/statistics` entrega métricas colectivas acotadas a una única competición (`team`, `league`, `season`). Para evitar denominadores inconsistentes (por ejemplo, dividir los goles del jugador en liga + Champions entre los goles del club solo en liga), **todas las cuotas relativas se calculan acotando tanto el numerador como el denominador a la liga principal** (`primary_league_identity`):

$$\text{minutes\_share\_pct} = \frac{\text{minutes}_{\text{player, primary}}}{\text{played}_{\text{club, primary}} \times 90} \times 100$$

$$\text{goal\_share\_pct} = \frac{\text{goals}_{\text{player, primary}}}{\text{GF}_{\text{club, primary}}} \times 100$$

$$\text{ga\_share\_pct} = \frac{\text{goals}_{\text{player, primary}} + \text{assists}_{\text{player, primary}}}{\text{GF}_{\text{club, primary}}} \times 100$$

$$\text{card\_share\_pct} = \frac{(\text{yellow} + \text{yellowred} + \text{red})_{\text{player, primary}}}{\text{cards\_total}_{\text{club, primary}}} \times 100$$

### 3.6 Enriquecimiento competitivo `ClubElo` (`_elo`)

Para contextualizar el rendimiento individual según la dificultad competitiva del club y la liga sin consumir cuota de API-Football, se cruza cada `(season, team_id)` contra un snapshot de mitad de temporada de **ClubElo** fechado el `{season + 1}-01-15`:

- `team_elo_elo`: rating Elo del club en dicho snapshot.
- `league_avg_elo_elo`: promedio Elo de todos los clubes que comparten el mismo `(country, level)` en el snapshot:

$$\text{league\_avg\_elo} = \frac{1}{|L|} \sum_{c \in L} \text{Elo}_c$$

- `team_vs_league_elo_diff_elo`: brecha competitiva del club respecto a su propia liga:

$$\text{team\_vs\_league\_elo\_diff} = \text{team\_elo} - \text{league\_avg\_elo}$$

La resolución de nombres utiliza coincidencia exacta, tabla de alias curados (`TEAM_ALIASES`), normalización Unicode sin tokens genéricos (`FC`, `CF`, `SC`, etc.) y *fuzzy matching* (`difflib`, umbral `0.78`). El cliente soporta caché local en disco (`~/.cache/api-football-data/clubelo/`) y archivo histórico de respaldo en GitHub; durante la consolidación Gold (`build_gold_lake.py`), se invoca en modo estrictamente `offline=True` (cero llamadas de red).

---

## 4. Temporada activa, estado de actividad y sincronización anual

### 4.1 Gobernanza desde `config/competitions.json`

El archivo `config/competitions.json` define de forma explícita la temporada activa del lago de datos:

```json
{
  "active_season": 2026,
  "active_season_label": "2026-2027",
  "default_last_n_seasons": 6
}
```

Este valor gobierna dos variables clave de identidad en la capa Gold:

1. **`is_current_season_identity`**: booleano calculado como $\text{season\_identity} == \text{active\_season}$. Permite distinguir en análisis longitudinales las temporadas cerradas (`False`) de la temporada todavía en disputa (`True`, con volumen parcial de partidos).
2. **`last_season_seen_identity` y `activity_status_identity`**:
   - Para cada `player_id`, se calcula la última temporada en la que registró participación efectiva:
     $$\text{last\_season\_seen}(p) = \max\left\{\, s \;\middle|\; \text{appearances}_{p,s} > 0 \;\lor\; \text{minutes}_{p,s} > 0 \,\right\}$$
   - El estado de actividad se clasifica como:
     $$\text{activity\_status}(p) = \begin{cases} \texttt{"active"} & \text{si } \text{last\_season\_seen}(p) \ge \text{active\_season} - 1 \\ \texttt{"inactive\_or\_retired"} & \text{en caso contrario} \end{cases}$$

El margen de tolerancia de 1 temporada ($\text{active\_season} - 1$) evita clasificar falsamente como retirados a jugadores cuya liga local tiene calendario distinto, que aún no debutan en el inicio del curso activo o que atraviesan una lesión de larga duración.

### 4.2 Flujo operativo de sincronización anual

#### A. Refrescar y cerrar la temporada `2026-2027` (en julio, al finalizar el calendario)

Cuando concluye la temporada `2026-2027`, se re-descarga únicamente la partición `season=2026` en Bronze para capturar las estadísticas finales completas y se regenera la tabla Gold offline:

```bash
python3 scripts/fetch_league_harvest.py --seasons 2026 --refresh
python3 scripts/build_gold_lake.py
```

#### B. Abrir la nueva temporada `2027-2028`

1. Actualizar los metadatos de temporada activa en `config/competitions.json`:
   ```json
   "active_season": 2027,
   "active_season_label": "2027-2028"
   ```
2. Ingerir la nueva partición `season=2027` en Bronze (las temporadas anteriores cerradas no se vuelven a descargar):
   ```bash
   python3 scripts/fetch_league_harvest.py --seasons 2027
   ```
3. Regenerar la tabla maestra Gold de forma 100 % offline (actualizando automáticamente `is_current_season_identity`, `last_season_seen_identity` y `activity_status_identity` para todo el histórico):
   ```bash
   python3 scripts/build_gold_lake.py
   ```
