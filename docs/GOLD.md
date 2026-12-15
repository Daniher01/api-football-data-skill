# Capa Gold (`gold/`) — Especificación Analítica y Modelado

Especificación de la tabla analítica implementada **`gold/player_season_club_gold.csv.gz`** (generada offline mediante `scripts/build_gold_layer.py` a partir de la [Capa Silver](SILVER.md), `silver/player_season_club.csv`).

Mientras que la Capa Silver preserva exclusivamente hechos y métricas observables (**102 columnas**), la Capa Gold incorpora transformaciones estadísticas orientadas a comparación homogénea, scouting cuantitativo, rankings por contexto competitivo y análisis de percentiles, conformando un esquema total de **218 columnas**.

---

## Resumen del esquema (218 columnas)

| Bloque | Cantidad | Descripción |
| --- | ---: | --- |
| Columnas Silver base | 102 | Todas las columnas de `silver/player_season_club.csv` preservadas en su orden original |
| Control de cohorte (`_gold`) | 3 | Bandera de elegibilidad de muestra y tamaños de cohorte por liga y global |
| Métricas invertidas (`_inv_`) | 5 | Negación de métricas con polaridad negativa (más alto = mejor) |
| Doble estandarización (`_z_*`, `_pctl_*`) | 108 | 27 métricas clave × 4 columnas (`z_league`, `pctl_league`, `z_global`, `pctl_global`) |
| **Total** | **218** | Esquema completo de `gold/player_season_club_gold.csv.gz` |

---

## 1. Columnas de control de cohorte (3 columnas)

Se añaden inmediatamente después de las 102 columnas Silver para transparentar la elegibilidad muestral y el tamaño efectivo de los grupos de comparación:

| Columna Gold | Tipo | Regla de cálculo |
| --- | --- | --- |
| `is_qualified_sample_gold` | `bool` | `True` si `minutes_participation >= min_minutes` (por defecto `600`); `False` en caso contrario o si es nulo |
| `league_cohort_size_gold` | `int` | Número de filas calificadas (`is_qualified_sample_gold == True`) que comparten `(season_identity, primary_league_id_identity, position_identity)` |
| `global_cohort_size_gold` | `int` | Número de filas calificadas (`is_qualified_sample_gold == True`) que comparten `(season_identity, position_identity)` |

> Las filas no calificadas (`minutes_participation < 600` o nulo) **se preservan íntegras** en la tabla Gold con `is_qualified_sample_gold = False`, sus columnas `_inv_` calculadas y todas las columnas de Z-score y percentil en `null` (vacío).

---

## 2. Métricas negativas invertidas (`_inv_`, 5 columnas)

Para las métricas donde un valor menor indica mejor rendimiento, se generan columnas espejo con signo invertido para **todas las filas**:

```text
metrica_inv = 0.0   si valor == 0
metrica_inv = -valor si valor != 0
metrica_inv = null  si valor es null
```

*(Se evita explícitamente el cero negativo `-0.0` y se preserva `null` sin imputación.)*

| Columna Gold | Columna base en Silver | Fórmula | Interpretación |
| --- | --- | --- | --- |
| `penalties_missed_inv_offensive` | `penalties_missed_offensive` | `-penalties_missed_offensive` | Penales fallados invertido (más alto = mejor) |
| `dribbled_past_p90_inv_defensive` | `dribbled_past_p90_defensive` | `-dribbled_past_p90_defensive` | Veces regateado por 90 invertido (más alto = mejor) |
| `fouls_committed_p90_inv_defensive` | `fouls_committed_p90_defensive` | `-fouls_committed_p90_defensive` | Faltas cometidas por 90 invertido (más alto = mejor) |
| `yellow_cards_p90_inv_defensive` | `yellow_cards_p90_defensive` | `-yellow_cards_p90_defensive` | Tarjetas amarillas por 90 invertido (más alto = mejor) |
| `goals_conceded_p90_inv_defensive` | `goals_conceded_p90_defensive` | `-goals_conceded_p90_defensive` | Goles encajados por 90 invertido (más alto = mejor) |

### Ejemplo numérico

Supongamos dos defensores en `fouls_committed_p90_defensive`:

- Jugador A comete `0.5` faltas por 90 minutos → `fouls_committed_p90_inv_defensive = -0.5`
- Jugador B comete `2.5` faltas por 90 minutos → `fouls_committed_p90_inv_defensive = -2.5`

Como `-0.5 > -2.5`, menos faltas cometidas equivale a un número más alto (mejor rendimiento), alineando la polaridad antes de calcular Z-scores y percentiles.

---

## 3. Doble Z-score y percentil empírico de punto medio (27 × 4 = 108 columnas)

Sobre las **27 métricas clave** se calculan cuatro columnas por métrica `m`:

- `{m}_z_league`: Z-score poblacional dentro de `(season_identity, primary_league_id_identity, position_identity)`
- `{m}_pctl_league`: percentil empírico de punto medio (`0.0`–`100.0`) dentro de la cohorte de liga
- `{m}_z_global`: Z-score poblacional dentro de `(season_identity, position_identity)`
- `{m}_pctl_global`: percentil empírico de punto medio (`0.0`–`100.0`) dentro de la cohorte global

### Reglas estadísticas estrictas

1. **Filtro de muestra (`min_minutes = 600`)**: solo las filas con `is_qualified_sample_gold == True` participan en las distribuciones de referencia y reciben Z-scores/percentiles.
2. **Umbral mínimo de cohorte (`min_cohort = 15`)**: para cada métrica y cohorte (liga o global), los estadísticos se calculan únicamente si existen al menos **15 valores no nulos** entre los jugadores calificados de esa cohorte. Si la cohorte de liga tiene `< 15` valores no nulos pero la cohorte global alcanza `>= 15`, las columnas `_league` quedan en `null` mientras que las columnas `_global` sí se calculan.
3. **Tratamiento estricto de `null`**: los valores faltantes (`None` / `""`) se ignoran por completo al calcular media, desviación estándar y ordenamiento empírico, y permanecen `null` en la salida (nunca se imputan como `0`).
4. **Z-score poblacional**:
   $$z = \frac{x - \mu}{\sigma_{\text{pop}}}$$
   Redondeado a **4 decimales**. Si $\sigma_{\text{pop}} = 0$ (distribución constante), se asigna `0.0`.
5. **Percentil empírico de punto medio** (*midpoint empirical percentile*):
   Sobre la lista ordenada de $n$ valores no nulos de la cohorte, utilizando búsqueda binaria (`bisect_left` = `lo`, `bisect_right` = `hi`):
   $$\text{pct} = \frac{\text{lo} + 0.5 \cdot (\text{hi} - \text{lo})}{n} \times 100$$
   Redondeado a **1 decimal** en el rango `0.0`–`100.0`. El uso del punto medio maneja empates de forma simétrica (por ejemplo, una distribución constante produce exactamente `50.0`).

### Las 27 métricas estandarizadas

1. `rating_weighted_participation`
2. `lineup_rate_pct_participation`
3. `goals_p90_offensive`
4. `assists_p90_offensive`
5. `ga_p90_offensive`
6. `shots_total_p90_offensive`
7. `shots_on_p90_offensive`
8. `shot_accuracy_pct_offensive`
9. `passes_total_p90_offensive`
10. `passes_key_p90_offensive`
11. `dribbles_success_p90_offensive`
12. `dribble_success_pct_offensive`
13. `fouls_drawn_p90_offensive`
14. `tackles_total_p90_defensive`
15. `blocks_p90_defensive`
16. `interceptions_p90_defensive`
17. `defensive_actions_p90_defensive`
18. `duels_won_p90_defensive`
19. `duels_won_pct_defensive`
20. `saves_p90_defensive`
21. `dribbled_past_p90_inv_defensive`
22. `fouls_committed_p90_inv_defensive`
23. `yellow_cards_p90_inv_defensive`
24. `goals_conceded_p90_inv_defensive`
25. `minutes_share_pct_club_share`
26. `ga_share_pct_club_share`
27. `availability_rate_pct_availability`

---

## 4. Clasificación por niveles (`tier`) en tiempo de consulta / MCP

La etiqueta categórica `tier` **no se materializa** en el CSV de la Capa Gold para evitar redundancia de almacenamiento y mantener la tabla compacta. Se deriva de forma determinista en tiempo de consulta (capa SQL / MCP) a partir de cualquiera de las columnas de percentil (`_pctl_league` o `_pctl_global`):

| `tier` | Rango de percentil (`pct`) |
| --- | --- |
| `elite` | `pct >= 90` |
| `above_avg` | `70 <= pct < 90` |
| `average` | `30 <= pct < 70` |
| `below_avg` | `pct < 30` |

---

## 5. Ejecución del pipeline

```bash
python3 scripts/build_gold_layer.py \
  --silver-file data_lake/silver/player_season_club.csv \
  --out-file data_lake/gold/player_season_club_gold.csv \
  --min-minutes 600 \
  --min-cohort 15 \
  --gzip
```

- Admite tanto `.csv` como `.csv.gz` en `--silver-file`.
- Escribe tanto el CSV sin comprimir como el archivo `.csv.gz` de forma atómica (mediante archivo temporal y reemplazo).

---

## 6. Similitud de jugadores Top-10 (`gold/player_similarity_top10.csv.gz`)

Tabla analítica normalizada de **13 columnas** generada offline mediante `scripts/build_similarity_top10.py` a partir de `gold/player_season_club_gold.csv` (o `.csv.gz`). Calcula los **Top-K** (por defecto `10`) jugadores más similares a cada registro calificado usando similitud coseno sobre vectores estandarizados por pool.

- **Cero dependencias obligatorias**: ejecuta en Python 3.10+ puro (stdlib) y detecta automáticamente `numpy` cuando está disponible para acelerar el cálculo por lotes en `float32` (`uv run --with numpy python3 ...`).

### 6.1 Elegibilidad y pools aislados

Solo participan filas calificadas (`is_qualified_sample_gold == True`) que cumplan con la cobertura mínima de variables del pool (`--min-feature-coverage`, por defecto `0.5`, descartando filas con más de 50 % de valores nulos en las métricas del pool).

1. **Pool `outfield`** (`position_identity != "Goalkeeper"`):
   Agrupa conjuntamente a defensores, mediocampistas y delanteros (`Defender`, `Midfielder`, `Attacker`, `Forward`) para habilitar emparejamientos interposicionales de jugadores híbridos o reconvertibles. Utiliza **18 variables conductuales no redundantes**:
   - Ofensivas (10): `goals_p90_offensive`, `assists_p90_offensive`, `shots_total_p90_offensive`, `shots_on_p90_offensive`, `shot_accuracy_pct_offensive`, `passes_total_p90_offensive`, `passes_key_p90_offensive`, `dribbles_success_p90_offensive`, `dribble_success_pct_offensive`, `fouls_drawn_p90_offensive`.
   - Defensivas y disciplina invertida (8): `tackles_total_p90_defensive`, `blocks_p90_defensive`, `interceptions_p90_defensive`, `duels_won_p90_defensive`, `duels_won_pct_defensive`, `dribbled_past_p90_inv_defensive`, `fouls_committed_p90_inv_defensive`, `yellow_cards_p90_inv_defensive`.

2. **Pool `goalkeeper`** (`position_identity == "Goalkeeper"`):
   Aislado estrictamente del pool de campo. Utiliza **6 variables específicas de portero**:
   - `saves_p90_defensive`, `goals_conceded_p90_inv_defensive`, `passes_total_p90_offensive`, `rating_weighted_participation`, `clean_sheet_pct_club_context`, `availability_rate_pct_availability`.

### 6.2 Transformación vectorial y similitud coseno

Dentro de cada pool:

1. **Estandarización por variable**: para cada métrica $j$ sobre todos los valores no nulos del pool, $z_{i,j} = (x_{i,j} - \mu_j) / \sigma_{\text{pop},j}$ (si $\sigma_{\text{pop},j} = 0$, $z_{i,j} = 0$).
2. **Recorte (*clipping*) e imputación**: cada $z_{i,j}$ se recorta al rango $[-4.0, 4.0]$ para contener valores atípicos extremos y cualquier valor nulo restante se imputa a `0.0` (media del pool).
3. **Normalización L2**: $\mathbf{u}_i = \mathbf{z}_i / \|\mathbf{z}_i\|_2$.
4. **Similitud coseno**: $\cos(\mathbf{u}_t, \mathbf{u}_c) = \mathbf{u}_t \cdot \mathbf{u}_c$, proyectada a porcentaje `similarity_pct = round(min(1.0, max(0.0, cos)) * 100.0, 1)`.

### 6.3 Alcances (`scope`) y deduplicación estricta

Para cada fila objetivo (`target_record_id`) se generan dos listas Top-K independientes, excluyendo siempre cualquier coincidencia del propio jugador (`similar_player_id != target.player_id`):

- **`current`**: compara estrictamente contra filas calificadas de la temporada activa (`season_identity == active_season`, actualmente `2026`), sin respaldo (*fallback*) a temporadas anteriores aunque `last_season_seen_identity == active_season`. Si un jugador cuenta con más de una etapa calificada en `active_season` (por ejemplo, tras un traspaso a mitad de temporada), se conserva exactamente **1 registro** eligiendo el de mayor `minutes_participation` (con desempate determinista por `record_id_identity`). Por defecto `active_season` toma el máximo `season_identity` con `is_current_season_identity == True`.
- **`historical`**: compara estrictamente contra **temporadas pasadas cerradas** (`season_identity < active_season`, actualmente `2021`–`2025`). Además de excluir al propio jugador (`target.player_id`), excluye todos los `similar_player_id` que ya aparecieron en los primeros `--exclude-current-top-n` resultados (por defecto `5`) de la lista `current` del mismo objetivo, evitando solapamiento entre ambas vistas. Aplica **deduplicación estricta por `similar_player_id`**, conservando como máximo **1 temporada por jugador candidato** (gana la temporada con mayor similitud coseno) hasta completar los `K` jugadores históricos únicos.

### 6.4 Esquema normalizado (13 columnas)

| Columna | Tipo | Descripción |
| --- | --- | --- |
| `target_record_id` | `str` | `record_id_identity` de la temporada-club objetivo |
| `target_label` | `str` | Etiqueta legible del objetivo (`Jugador \| Club \| Temporada`) |
| `pool` | `str` | Pool de comparación (`outfield` o `goalkeeper`) |
| `scope` | `str` | Alcance de búsqueda (`historical` o `current`) |
| `rank` | `int` | Posición de similitud (`1` a `K`) |
| `similar_record_id` | `str` | `record_id_identity` de la temporada-club más similar |
| `similar_player_id` | `str` | `player_id_identity` único del jugador similar (deduplicado por alcance) |
| `similar_label` | `str` | Etiqueta legible del jugador similar (`Jugador \| Club \| Temporada`) |
| `similar_position` | `str` | `position_identity` del jugador similar |
| `similarity_pct` | `float` | Similitud coseno en escala `0.0`–`100.0` (1 decimal) |
| `league_elo_gap` | `float \| null` | `round(similar_league_avg_elo - target_league_avg_elo, 1)` si ambos existen; vacío si falta alguno |
| `top_3_closest_metrics` | `str` | Hasta 3 nombres cortos de métricas (sin sufijo de dominio, separados por `;`) con mayor contribución positiva $u_{t,j} \cdot u_{c,j}$ |
| `top_2_diff_metrics` | `str` | 2 nombres cortos de métricas (separados por `;`) con mayor diferencia absoluta $\|z_{t,j} - z_{c,j}\|$ |

### 6.5 Ejecución del pipeline de similitud

```bash
uv run --with numpy python3 scripts/build_similarity_top10.py \
  --gold-file data_lake/gold/player_season_club_gold.csv \
  --out-file data_lake/gold/player_similarity_top10.csv \
  --top-k 10 \
  --min-feature-coverage 0.5 \
  --gzip
```

---

## 7. Perfil de Estilo de Club (`gold/club_season_style_gold.csv.gz`)

Generada de forma offline mediante `scripts/build_club_style.py`, esta tabla analítica extiende las **30 columnas factuales** de `silver/club_season_style.csv` hasta **47 columnas** para describir el estilo de juego de cada club por temporada:

- **16 columnas de percentil empírico de punto medio (`0.0`–`100.0`)**: pares `_pctl_league` (calculado solo cuando `league_clubs_count >= 8` y existen al menos 8 valores no nulos en la liga-temporada) y `_pctl_global` (sobre todos los clubes de la temporada) para 8 métricas:
  1. `passes_pg`
  2. `key_passes_pg`
  3. `shots_pg`
  4. `dribbles_success_pg`
  5. `defensive_actions_pg`
  6. `fouls_committed_pg`
  7. `goals_for_pg`
  8. `goals_against_inv_pg` (polaridad invertida sobre `goals_against_pg`: menos goles encajados equivale a un percentil más alto)
- **1 columna de etiquetas deterministas (`style_tags`)**: hasta 4 etiquetas separadas por `; ` inferidas a partir de los percentiles `vs. Liga`:
  - `passes_pg_pctl_league >= 75` → `Dominio asociativo`
  - `passes_pg_pctl_league <= 25` → `Juego directo`
  - `shots_pg_pctl_league >= 75` → `Alto volumen ofensivo`
  - `dribbles_success_pg_pctl_league >= 75` → `Desequilibrio 1v1`
  - `goals_against_inv_pg_pctl_league >= 75` → `Solidez defensiva`
  - `defensive_actions_pg_pctl_league >= 75` → `Alta presión defensiva`
  - `fouls_committed_pg_pctl_league >= 75` → `Juego físico`
