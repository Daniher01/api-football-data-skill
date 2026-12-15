# Capa Silver (`silver/player_season_club.csv`) — Diccionario de Datos Factual

Especificación del dataset consolidado de la **Capa Silver** a nivel **`jugador-club-temporada`** construido de forma determinista a partir de la capa Bronze (**API-Football v3**: `/players`, `/injuries`, `/teams/statistics`, **ClubElo** y **Transfermarkt**).

La Capa Silver contiene **102 columnas puras y factuales**: almacena únicamente métricas observables, totales agregados, tasas por 90 minutos, porcentajes recalculados y contexto objetivo. No incluye transformaciones analíticas de modelado como métricas invertidas (`_inv_`) ni estandarizaciones (`Z-score`), las cuales pertenecen a la [Capa Gold](GOLD.md).

## Convenciones del esquema

- **Sufijo de dominio obligatorio** al final de cada columna:
  - `_identity` — Identificación del jugador, club y temporada.
  - `_participation` — Participación, minutos, titularidad y rating.
  - `_offensive` — Producción ofensiva, creación, pases y regates.
  - `_defensive` — Acciones defensivas, duelos, disciplina y portería.
  - `_availability` — Lesiones, sanciones y disponibilidad.
  - `_club_context` — Rendimiento colectivo y esquema táctico del club.
  - `_club_share` — Peso relativo del jugador sobre los totales del club.
  - `_elo` — Fuerza competitiva del club y la liga vía ClubElo (sin consumir cuota de API-Football).
  - `_market` — Valor de mercado histórico en EUR y expiración de contrato vía Transfermarkt offline (CC0, sin consumir cuota de API-Football).
- **Métricas por 90 minutos (`_p90_`)**: se calculan automáticamente sobre **todas** las métricas de volumen contable mediante `(valor / minutes_participation) * 90` siempre que `minutes_participation > 0` (si es `0`, queda `null`). No aplica a porcentajes, promedios ni campos de contexto.
- **Competiciones incluidas**: solo competiciones oficiales de club (se excluyen amistosos y selecciones).
- **Tasas y porcentajes (`_pct_`)**: se recalculan siempre desde los totales acumulados de la temporada (nunca promediando porcentajes entre competiciones).

---

## 1. Identidad (`_identity`)

| Columna | Origen | Qué significa |
| --- | --- | --- |
| `record_id_identity` | Calculado (`{player_id}_{team_id}_{season}`) | Clave primaria determinista única por registro `jugador-club-temporada` |
| `record_label_identity` | Calculado (`{player_name} \| {team_name} \| {season}`) | Etiqueta legible del registro `jugador-club-temporada` (ej. `R. Bürki \| St. Louis City \| 2026`) |
| `player_id_identity` | API (`player.id`) | ID único del jugador en API-Football |
| `player_name_identity` | API (`player.name`) | Nombre deportivo del jugador |
| `birth_date_identity` | API (`player.birth.date`) | Fecha de nacimiento (`YYYY-MM-DD`) |
| `age_identity` | Calculado (`season - año_nac`) | Edad del jugador al inicio de la temporada |
| `nationality_identity` | API (`player.nationality`) | Nacionalidad |
| `position_identity` | API (`games.position`) | Posición declarada (`Attacker`, `Midfielder`, `Defender`, `Goalkeeper`) |
| `sub_position_identity` | Transfermarkt (`sub_position`) | Sub-posición específica del jugador (ej. `Centre-Forward`, `Central Midfield`; `null` si no hay coincidencia) |
| `preferred_foot_identity` | Transfermarkt (`foot`) | Pie hábil declarado (`left`, `right`, `both`; `unknown` si no consta o no hay coincidencia) |
| `season_identity` | API (`league.season`) | Año de inicio de temporada (ej. `2024` = 2024/25) |
| `is_current_season_identity` | Calculado (`season == active_season`) | Indica si la fila corresponde a la temporada activa (`True`) o a una temporada cerrada (`False`) |
| `last_season_seen_identity` | Calculado (`max(season)` por `player_id`) | Última temporada registrada para ese `player_id` en el dataset (incluyendo registros con 0 minutos) |
| `team_id_identity` | API (`team.id`) | ID único del club |
| `team_name_identity` | API (`team.name`) | Nombre del club |
| `primary_league_identity` | Calculado (liga con más minutos) | Competición principal disputada en esa temporada |
| `primary_league_id_identity` | API (`league.id` de la liga principal) | ID único de la competición principal en API-Football (desambigua nombres repetidos como `Serie A` o `Premier League`) |
| `primary_league_country_identity` | API (`league.country` de la liga principal) | País o ámbito geográfico de la competición principal (ej. `Spain`, `England`, `Egypt`, `Brazil`) |
| `competitions_count_identity` | Calculado | Número de competiciones oficiales jugadas en ese club |

---

## 2. Participación (`_participation`)

| Columna | Origen | Qué significa |
| --- | --- | --- |
| `appearances_participation` | API (`games.appearences`) | Partidos oficiales disputados |
| `lineups_participation` | API (`games.lineups`) | Partidos iniciados como titular |
| `lineup_rate_pct_participation` | Calculado (`lineups / appearances * 100`) | Porcentaje de apariciones como titular |
| `minutes_participation` | API (`games.minutes`) | Minutos totales disputados |
| `minutes_per_app_participation` | Calculado (`minutes / appearances`) | Promedio de minutos por partido jugado |
| `sub_in_participation` | API (`substitutes.in`) | Veces que entró desde el banquillo |
| `sub_out_participation` | API (`substitutes.out`) | Veces que fue sustituido |
| `bench_participation` | API (`substitutes.bench`) | Veces convocado en el banquillo (haya entrado o no) |
| `captain_apps_participation` | API (`games.captain`) | Partidos disputados como capitán |
| `rating_weighted_participation` | Calculado ($\frac{\sum \text{rating}_i \cdot \text{min}_i}{\sum \text{min}_i}$) | Calificación media ponderada por minutos reales |

---

## 3. Ofensivas (`_offensive`)

| Columna | Origen | Qué significa |
| --- | --- | --- |
| `goals_offensive` | API (`goals.total`) | Goles totales |
| `goals_p90_offensive` | Calculado (`goals / min * 90`) | Goles por 90 minutos |
| `assists_offensive` | API (`goals.assists`) | Asistencias totales |
| `assists_p90_offensive` | Calculado (`assists / min * 90`) | Asistencias por 90 minutos |
| `goal_contributions_offensive` | Calculado (`goals + assists`) | Participaciones directas en gol (G+A) |
| `ga_p90_offensive` | Calculado (`(G+A) / min * 90`) | Goles + asistencias por 90 minutos |
| `shots_total_offensive` | API (`shots.total`) | Tiros totales intentados |
| `shots_total_p90_offensive` | Calculado (`shots_total / min * 90`) | Tiros totales por 90 minutos |
| `shots_on_offensive` | API (`shots.on`) | Tiros a puerta |
| `shots_on_p90_offensive` | Calculado (`shots_on / min * 90`) | Tiros a puerta por 90 minutos |
| `shot_accuracy_pct_offensive` | Calculado (`shots_on / shots_total * 100`) | Porcentaje de tiros dirigidos a puerta |
| `goals_per_shot_offensive` | Calculado (`goals / shots_total`) | Tasa de conversión de tiro en gol |
| `passes_total_offensive` | API (`passes.total`) | Pases totales registrados |
| `passes_total_p90_offensive` | Calculado (`passes_total / min * 90`) | Pases totales por 90 minutos |
| `passes_key_offensive` | API (`passes.key`) | Pases clave (generan un tiro de un compañero) |
| `passes_key_p90_offensive` | Calculado (`passes_key / min * 90`) | Pases clave por 90 minutos |
| `dribbles_attempts_offensive` | API (`dribbles.attempts`) | Regates intentados |
| `dribbles_attempts_p90_offensive` | Calculado (`attempts / min * 90`) | Regates intentados por 90 minutos |
| `dribbles_success_offensive` | API (`dribbles.success`) | Regates completados con éxito |
| `dribbles_success_p90_offensive` | Calculado (`success / min * 90`) | Regates exitosos por 90 minutos |
| `dribble_success_pct_offensive` | Calculado (`success / attempts * 100`) | Efectividad en el 1v1 ofensivo |
| `fouls_drawn_offensive` | API (`fouls.drawn`) | Faltas recibidas |
| `fouls_drawn_p90_offensive` | Calculado (`fouls_drawn / min * 90`) | Faltas recibidas por 90 minutos |
| `penalties_won_offensive` | API (`penalty.won`) | Penales provocados |
| `penalties_scored_offensive` | API (`penalty.scored`) | Penales anotados |
| `penalties_missed_offensive` | API (`penalty.missed`) | Penales fallados |

---

## 4. Defensivas y Disciplina (`_defensive`)

| Columna | Origen | Qué significa |
| --- | --- | --- |
| `tackles_total_defensive` | API (`tackles.total`) | Entradas totales |
| `tackles_total_p90_defensive` | Calculado (`tackles / min * 90`) | Entradas por 90 minutos |
| `blocks_defensive` | API (`tackles.blocks`) | Tiros o pases bloqueados |
| `blocks_p90_defensive` | Calculado (`blocks / min * 90`) | Bloqueos por 90 minutos |
| `interceptions_defensive` | API (`tackles.interceptions`) | Intercepciones de pase |
| `interceptions_p90_defensive` | Calculado (`interceptions / min * 90`) | Intercepciones por 90 minutos |
| `defensive_actions_defensive` | Calculado (`tackles + blocks + interceptions`) | Acciones defensivas totales |
| `defensive_actions_p90_defensive` | Calculado (`actions / min * 90`) | Acciones defensivas por 90 minutos |
| `duels_total_defensive` | API (`duels.total`) | Duelos totales disputados |
| `duels_total_p90_defensive` | Calculado (`duels_total / min * 90`) | Duelos disputados por 90 minutos |
| `duels_won_defensive` | API (`duels.won`) | Duelos ganados |
| `duels_won_p90_defensive` | Calculado (`duels_won / min * 90`) | Duelos ganados por 90 minutos |
| `duels_won_pct_defensive` | Calculado (`duels_won / duels_total * 100`) | Porcentaje de duelos ganados |
| `dribbled_past_defensive` | API (`dribbles.past`) | Veces superado por regate rival |
| `dribbled_past_p90_defensive` | Calculado (`past / min * 90`) | Veces regateado por 90 minutos |
| `fouls_committed_defensive` | API (`fouls.committed`) | Faltas cometidas |
| `fouls_committed_p90_defensive` | Calculado (`committed / min * 90`) | Faltas cometidas por 90 minutos |
| `penalties_committed_defensive` | API (`penalty.commited`) | Penales cometidos |
| `yellow_cards_defensive` | API (`cards.yellow`) | Tarjetas amarillas |
| `yellow_cards_p90_defensive` | Calculado (`yellow / min * 90`) | Tarjetas amarillas por 90 minutos |
| `yellowred_cards_defensive` | API (`cards.yellowred`) | Expulsiones por doble amarilla |
| `red_cards_defensive` | API (`cards.red`) | Tarjetas rojas directas |
| `goals_conceded_defensive` | API (`goals.conceded`) | Goles encajados *(porteros)* |
| `goals_conceded_p90_defensive` | Calculado (`conceded / min * 90`) | Goles encajados por 90 minutos *(porteros)* |
| `saves_defensive` | API (`goals.saves`) | Paradas realizadas *(porteros)* |
| `saves_p90_defensive` | Calculado (`saves / min * 90`) | Paradas por 90 minutos *(porteros)* |
| `penalties_saved_defensive` | API (`penalty.saved`) | Penales atajados *(porteros)* |

---

## 5. Disponibilidad y Lesiones (`_availability`)

Fuente: `/injuries?player={id}&season={year}` (separando lesiones reales de sanciones/suspensiones).

| Columna | Origen | Qué significa |
| --- | --- | --- |
| `injury_fixtures_missed_availability` | API (`/injuries`, sin sanciones) | Partidos oficiales perdidos por lesión |
| `injury_episodes_availability` | Calculado (saltos > 14 días entre fechas) | Número estimado de bajas distintas en la temporada |
| `injury_reasons_availability` | API (`reason` únicos) | Motivos registrados (ej. `Muscle Injury; Thigh Injury`) |
| `suspension_fixtures_missed_availability` | API (`/injuries`, motivo sanción) | Partidos perdidos por suspensión/tarjeta |
| `availability_rate_pct_availability` | Calculado (`apps / (apps + missed) * 100`) | Tasa de disponibilidad efectiva |

---

## 6. Contexto del Club (`_club_context`) y Cuota sobre el Club (`_club_share`)

Fuente: `/teams/statistics?team={team_id}&league={primary_league_id}&season={year}` (1 request cacheable por club-liga-temporada).

| Columna | Origen | Qué significa |
| --- | --- | --- |
| `primary_formation_club_context` | API (`lineups`, formación más usada) | Esquema táctico dominante del equipo (ej. `4-2-3-1`) |
| `matches_club_context` | API (`fixtures.played.total`) | Partidos disputados por el club en su liga principal |
| `win_rate_pct_club_context` | Calculado (`wins / played * 100`) | Porcentaje de victorias del club |
| `goals_for_pg_club_context` | Calculado (`GF / played`) | Goles a favor por partido del club |
| `goals_against_pg_club_context` | Calculado (`GC / played`) | Goles en contra por partido del club |
| `clean_sheet_pct_club_context` | Calculado (`clean_sheet / played * 100`) | Porcentaje de porterías a cero del club |
| `minutes_share_pct_club_share` | Calculado (`min_jug / (PJ_club * 90) * 100`) | Porcentaje de minutos totales del club jugados por el futbolista |
| `goal_share_pct_club_share` | Calculado (`goles_jug / GF_club * 100`) | Cuota goleadora del jugador sobre los goles del club |
| `ga_share_pct_club_share` | Calculado (`(G+A)_jug / GF_club * 100`) | Cuota ofensiva total (G+A) sobre los goles del club |
| `card_share_pct_club_share` | Calculado (`tarj_jug / tarj_club * 100`) | Cuota disciplinaria sobre el total de tarjetas del club |

---

## 7. Contexto Competitivo Elo (`_elo`)

Fuente: **ClubElo** (enriquecimiento gratuito con caché local en disco y respaldo automático, sin consumir cuota de API-Football).

| Columna | Origen | Qué significa |
| --- | --- | --- |
| `team_elo_elo` | ClubElo (snapshot de temporada) | Rating Elo del club del jugador en esa temporada |
| `league_avg_elo_elo` | Calculado (media Elo de la liga) | Rating Elo promedio de los clubes de esa liga en esa temporada |
| `team_vs_league_elo_diff_elo` | Calculado (`team_elo - league_avg_elo`) | Brecha del club frente a su propia liga (`+` equipo dominante, `-` equipo de zona baja) |

---

## 8. Valor de Mercado y Contrato (`_market`)

Fuente: **Transfermarkt** (`dcaribou/transfermarkt-datasets`, licencia CC0, almacenado offline en `raw/_transfermarkt/` sin consumir cuota de API-Football).

| Columna | Origen | Qué significa |
| --- | --- | --- |
| `market_value_eur_market` | Transfermarkt (`player_valuations.csv.gz` / `players.csv.gz`) | Valor de mercado histórico en euros (EUR) más reciente dentro de la temporada (`[season-07-01, (season+1)-06-30]`), con respaldo hasta 18 meses previos; `null` si no existe valoración (nunca `0`) |
| `contract_expiration_date_market` | Transfermarkt (`players.csv.gz`) | Fecha de finalización de contrato (`YYYY-MM-DD`); `null` si no consta |

---

## 9. Métricas ideales no disponibles en API-Football v3

Documentadas para evitar falsas expectativas o alucinaciones de agentes:
- **Calidad de ocasión y creación**: `xG`, `npxG`, `xA`, grandes ocasiones creadas.
- **Progresión y posesión**: `xT`, pases/conducciones progresivas, posesión media del club *(necesaria para PAdj)*.
- **Táctica y espacial**: `PPDA`, altura de bloque, mapas de calor `(x, y)`.

---

## 10. Dataset Silver de Estilo de Club (`silver/club_season_style.csv.gz`)

Generado de forma offline mediante `scripts/build_club_style.py` combinando Bronze (`standings.json` y `team_statistics.json`) con la agregación por `(team_id, primary_league_id, season)` de `silver/player_season_club.csv`.

Contiene **30 columnas puramente factuales**:
- **Identidad y contexto de tabla**: `club_season_id`, `team_id`, `team_name`, `league_id`, `league_name`, `league_country`, `season`, `primary_formation`, `matches_played`, `league_clubs_count`, `league_rank`, `points`, `points_pg`, `goal_diff`, `table_tier` (`title_contender`, `upper_half`, `lower_half`, `relegation_zone`).
- **Rendimiento colectivo y Elo**: `win_rate_pct`, `goals_for_pg`, `goals_against_pg`, `clean_sheet_pct`, `failed_to_score_pct`, `team_elo`, `league_avg_elo`, `team_vs_league_elo_diff`.
- **Volumen colectivo por partido**: `passes_pg`, `key_passes_pg`, `shots_pg`, `dribbles_success_pg`, `defensive_actions_pg`, `fouls_committed_pg`, `cards_pg`.

### Regla estricta de nulos en ligas sin cobertura de eventos

Si un club presenta `SUM(passes_total_offensive) == 0`, `passes_pg` se almacena como `null` (nunca `0.0`). Del mismo modo, `key_passes_pg`, `shots_pg`, `dribbles_success_pg`, `defensive_actions_pg` y `fouls_committed_pg` se mantienen en `null` cuando la suma del club es `0` y la liga no cuenta con cobertura de eventos en esa temporada.
