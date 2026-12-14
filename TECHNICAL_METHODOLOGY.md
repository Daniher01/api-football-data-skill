# Cómo se calculan y unifican los datos del jugador

Cuando un futbolista juega en un club durante una temporada, sus números vienen repartidos entre distintas competiciones (por ejemplo, liga local y copa internacional). Este documento explica, en lenguaje sencillo, **cómo se unifica todo en una sola fila por jugador, club y temporada**.

*(Nota: si un jugador cambia de club a mitad de año, aparecen dos filas separadas ese año —una por cada club— para no mezclar contextos distintos. Los amistosos y partidos de selección quedan fuera).*

---

## 1. Variables que se suman (volumen acumulado)

Incluye todo lo que cuenta eventos reales en el campo: **partidos, titularidades, minutos jugados, goles, asistencias, tiros, pases, regates, entradas, bloqueos, intercepciones, duelos, faltas, tarjetas y paradas**.

- **Cómo se unifican**: se **suman** los totales de todas las competiciones oficiales que disputó con ese club en la temporada.
- **Ejemplo**: si jugó 2.400 minutos en Liga y 600 en Champions, su fila final refleja **3.000 minutos** totales.

---

## 2. Variables normalizadas por 90 minutos (`p90`)

Sirven para comparar de forma justa a un jugador que disputó 3.000 minutos con otro que disputó 1.200.

- **Cómo se calculan**: nunca se promedian los `p90` de cada torneo. Primero se suma el total de la estadística en toda la temporada y el total de minutos, y **al final** se divide entre los minutos jugados multiplicado por 90.
- **Si un jugador tiene 0 minutos**: sus métricas `p90` quedan vacías para no generar errores ni falsos ceros.

*(Nota: la Capa Silver conserva únicamente métricas factuales. Las transformaciones analíticas como las métricas negativas invertidas `_inv_` y la doble estandarización mediante Z-scores se especifican en la Capa Gold: véase [docs/GOLD.md](docs/GOLD.md)).*

---

## 3. Porcentajes y tasas de efectividad (`_pct_`)

Incluye **precisión de tiro, efectividad en regates, porcentaje de duelos ganados, tasa de titularidad y goles por tiro**.

- **Cómo se calculan**: **jamás se promedia un porcentaje con otro porcentaje**. Primero se suman todos los aciertos del año y todos los intentos del año, y recién al final se calcula el porcentaje real.
- **Por qué importa**: si un delantero acierta 1 de 1 tiro en un torneo (100%) y 5 de 20 en liga (25%), promediar porcentajes daría un engañoso 62,5%. Sumando totales primero da el dato real: 6 de 21 (**28,6%**).

---

## 4. Calificación / Rating del jugador (`rating_weighted`)

El rating sí es una nota sobre 10, por lo que no se puede sumar.

- **Cómo se calcula**: se hace un **promedio ponderado por minutos jugados**. Cada competición pesa exactamente en proporción al tiempo que el futbolista estuvo en cancha.
- **Por qué importa**: evita que un partido aislado de 45 minutos con nota baja (ej. `6,1`) arrastre hacia abajo el promedio de 35 partidos excelentes en liga (`7,6`).

---

## 5. Lesiones y disponibilidad (`_availability`)

- **Separación limpia**: se filtran los registros médicos para separar **lesiones reales** (musculares, rodilla, etc.) de **sanciones por tarjetas** (`suspension`), que se cuentan aparte.
- **Episodios de baja**: si entre dos partidos perdidos por lesión pasan más de **14 días**, se cuenta como un episodio nuevo de lesión distinto dentro de la misma temporada.
- **Disponibilidad**: compara los partidos que sí disputó frente al total de partidos en los que estuvo disponible o lesionado.

---

## 6. Contexto del club y peso del jugador (`_club_context` y `_club_share`)

Para interpretar si 10 goles son mucho o poco, hay que mirar en qué equipo jugó:

- **Contexto del club**: se toma la **liga principal** del jugador esa temporada para extraer la formación más usada por el equipo (ej. `4-2-3-1`), su porcentaje de victorias, goles a favor/en contra por partido y porterías a cero.
- **Cuota del jugador sobre el club**: compara los números del jugador en esa misma liga frente al total de su equipo —qué porcentaje de los minutos totales del club jugó, qué porcentaje de los goles del equipo produjo (`goal_share` y `ga_share`) y qué porcentaje de las tarjetas acumuló.

---

## 7. Nivel competitivo del club y su liga (`_elo`)

- Se toma el rating **ClubElo** del club a mitad de temporada y el **promedio Elo** de todos los equipos de esa misma liga.
- La columna de diferencia (`team_vs_league_elo_diff`) simplemente resta ambos valores:
  - **Número positivo** (ej. `+200`): jugó en un equipo muy dominante respecto al nivel medio de su liga.
  - **Número negativo** (ej. `-120`): jugó en un equipo de zona baja o recién ascendido.

---

## 8. Identificación temporal (`is_current_season` y `last_season_seen`)

- **`is_current_season_identity`**: marca `True` únicamente en las filas de la temporada activa actual (`2026`, correspondiente a `2026-2027`) y `False` en las anteriores.
- **`last_season_seen_identity`**: muestra en todas las filas del jugador cuál es el último año en el que aparece registrado en el dataset, lo que permite distinguir fácilmente quién sigue activo en la temporada actual de quién dejó de aparecer tras años anteriores.

---

## 9. Enriquecimiento offline de Transfermarkt (`sub_position`, `preferred_foot` y `_market`)

- Los atributos de perfil (`sub_position_identity`, `preferred_foot_identity`) y de mercado (`market_value_eur_market`, `contract_expiration_date_market`) se enriquecen de forma completamente offline desde el dataset público **Transfermarkt** (`dcaribou/transfermarkt-datasets`, licencia CC0) almacenado en `raw/_transfermarkt/`.
- El emparejamiento prioriza la **fecha de nacimiento exacta** junto con coincidencia de nombre normalizado (incluyendo iniciales abreviadas como `L. Messi` → `Lionel Messi`, apodos y desempate por club).
- Para `market_value_eur_market` se toma la valoración más reciente dentro de la ventana de la temporada (`[season-07-01, (season+1)-06-30]`), con respaldo a la valoración previa más cercana hasta 18 meses antes del cierre de temporada.
- **Valores por defecto seguros**: si no existe coincidencia o dato disponible, `preferred_foot_identity` toma el valor `"unknown"`, mientras que `sub_position_identity`, `market_value_eur_market` y `contract_expiration_date_market` quedan en `null` (nunca `0`).
