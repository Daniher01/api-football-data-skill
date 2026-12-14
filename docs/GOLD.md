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
| Doble estandarización (`_z_*`, `_pct_*`) | 108 | 27 métricas clave × 4 columnas (`z_league`, `pct_league`, `z_global`, `pct_global`) |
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
- `{m}_pct_league`: percentil empírico de punto medio (`0.0`–`100.0`) dentro de la cohorte de liga
- `{m}_z_global`: Z-score poblacional dentro de `(season_identity, position_identity)`
- `{m}_pct_global`: percentil empírico de punto medio (`0.0`–`100.0`) dentro de la cohorte global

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

La etiqueta categórica `tier` **no se materializa** en el CSV de la Capa Gold para evitar redundancia de almacenamiento y mantener la tabla compacta. Se deriva de forma determinista en tiempo de consulta (capa SQL / MCP) a partir de cualquiera de las columnas de percentil (`_pct_league` o `_pct_global`):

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

## 6. Similitud de arquetipos estática *(pendiente)*

Sección reservada para el módulo de perfiles y similitud entre jugadores (distancias y similitud coseno / euclidiana por rol táctico sobre los vectores de Z-score de la Capa Gold).
