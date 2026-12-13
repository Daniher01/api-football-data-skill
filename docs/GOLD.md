# Capa Gold (`gold/`) — Especificación Analítica y Modelado

Especificación de las columnas analíticas derivadas que se construyen sobre la [Capa Silver](SILVER.md) (`silver/player_season_club.csv`).

Mientras que la Capa Silver preserva exclusivamente hechos y métricas observables (96 columnas), la Capa Gold incorpora transformaciones orientadas a comparación estadística, rankings, scouting cuantitativo y modelos de similitud.

---

## 1. Métricas negativas invertidas (`_inv_`)

Para las métricas donde un valor menor indica mejor rendimiento, se generan columnas espejo con signo invertido mediante la fórmula:

```text
metrica_inv = -valor
```

*(Si el valor base en Silver es `null`, la columna invertida también permanece `null`).*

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

Como `-0.5 > -2.5`, menos faltas cometidas equivale a un número más alto (mejor rendimiento), alineando la polaridad de todas las variables antes de calcular Z-scores o índices compuestos.

---

## 2. Doble Z-score (estandarización)

Para comparar futbolistas en escalas homogéneas sin distorsiones por rol, liga o volumen de minutos, la Capa Gold proyectará una **doble estandarización** ($z = \frac{x - \mu}{\sigma}$):

1. **Z-score por liga**:
   - **Agrupación**: `season_identity`, `primary_league_identity` y `position_identity`.
   - **Control de muestra**: aplica un filtro mínimo de minutos (`minutes_participation`) para calcular la media ($\mu$) y desviación estándar ($\sigma$) del grupo de referencia, junto con reglas explícitas para muestras pequeñas (evitando divisiones por cero o $\sigma$ inestables en ligas/posiciones con pocos jugadores).
   - **Propósito**: medir cuánto sobresale un jugador dentro del contexto competitivo exacto de su propia liga y posición.

2. **Z-score global**:
   - **Agrupación**: `season_identity` y `position_identity` sobre el conjunto completo del dataset.
   - **Propósito**: posicionar al jugador frente a todo el universo de futbolistas de su misma posición en la misma temporada.

### Métricas objetivo

Ambas estandarizaciones se aplicarán sobre:
- Todas las métricas normalizadas por 90 minutos (`_p90_`),
- Porcentajes y tasas de efectividad (`_pct_`),
- Las 5 métricas negativas invertidas (`_inv_`).

---

## 3. Similitud de arquetipos estática *(pendiente)*

Sección reservada para el módulo de perfiles y similitud entre jugadores (distancias y similitud coseno / euclidiana por rol táctico).

- **Estado**: pendiente de ejecución.
- **Dependencia**: se calculará sobre los vectores de Z-score de la Capa Gold una vez completada la cosecha integral de los **372 bloques** del data lake.
