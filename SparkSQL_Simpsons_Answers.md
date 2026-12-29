# Introduction to Big Data — Spark SQL / Simpsons

## Answers page

Dataset: The Simpsons Dataset (Kaggle). Execution environment: local PySpark 4.3.0 with Jupyter Notebook.

## Data loading and SQL views

The following code loads three CSV datasets and creates the SQL views used by all queries:

```python
from pathlib import Path
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("SimpsonsSparkSQLHomework").getOrCreate()
DATA_DIR = Path.home() / "Downloads" / "archive"
```

```python
def load_table(csv_name, view_name):
    path = str(DATA_DIR / csv_name)
    df = (spark.read.option("header", "true")
          .option("inferSchema", "true")
          .option("multiLine", "true")
          .option("escape", '"')
          .csv(path))
    df.createOrReplaceTempView(view_name)
    print(f"{view_name}: {df.count()} rows")
    df.printSchema()
    return df

lines = load_table("simpsons_script_lines.csv", "lines_table")
locations = load_table("simpsons_locations.csv", "locations_table")
episodes = load_table("simpsons_episodes.csv", "episodes_table")
```

### Actual data loading output

```text
lines_table: 158271 rows
root
 |-- id: integer (nullable = true)
 |-- episode_id: integer (nullable = true)
 |-- number: integer (nullable = true)
 |-- raw_text: string (nullable = true)
 |-- timestamp_in_ms: string (nullable = true)
 |-- speaking_line: string (nullable = true)
 |-- character_id: string (nullable = true)
 |-- location_id: integer (nullable = true)
 |-- raw_character_text: string (nullable = true)
 |-- raw_location_text: string (nullable = true)
 |-- spoken_words: string (nullable = true)
 |-- normalized_text: string (nullable = true)
 |-- word_count: string (nullable = true)

locations_table: 4459 rows
root
 |-- id: integer (nullable = true)
 |-- name: string (nullable = true)
 |-- normalized_name: string (nullable = true)

episodes_table: 600 rows
root
 |-- id: integer (nullable = true)
 |-- image_url: string (nullable = true)
 |-- imdb_rating: double (nullable = true)
 |-- imdb_votes: double (nullable = true)
 |-- number_in_season: integer (nullable = true)
 |-- number_in_series: integer (nullable = true)
 |-- original_air_date: date (nullable = true)
 |-- original_air_year: integer (nullable = true)
 |-- production_code: string (nullable = true)
 |-- season: integer (nullable = true)
 |-- title: string (nullable = true)
 |-- us_viewers_in_millions: double (nullable = true)
 |-- video_url: string (nullable = true)
 |-- views: double (nullable = true)
```

## Exercise 1 — Springfield locations

**Task:** Find the first 50 locations containing “Springfield” (case-insensitive).

**Code:**

```python
q1 = """SELECT *
FROM locations_table
WHERE lower(name) LIKE '%springfield%'
ORDER BY name
LIMIT 50"""
print(q1)
spark.sql(q1).show(50, truncate=False)
```

**Actual Spark SQL output:**

```text
SELECT *
FROM locations_table
WHERE lower(name) LIKE '%springfield%'
ORDER BY name
LIMIT 50
+----+-------------------------------------------------+-------------------------------------------------+
|id  |name                                             |normalized_name                                  |
+----+-------------------------------------------------+-------------------------------------------------+
|2002|"SPRINGFIELD SQUARES" GAMESHOW SET               |springfield squares gameshow set                 |
|3826|1943 SPRINGFIELD                                 |1943 springfield                                 |
|686 |A SPRINGFIELD THEATER                            |a springfield theater                            |
|4450|ABOVE SPRINGFIELD                                |above springfield                                |
|494 |AERIAL VIEW OF SPRINGFIELD                       |aerial view of springfield                       |
|2411|Another Part Of Springfield Park                 |another part of springfield park                 |
|3090|Another Springfield Street                       |another springfield street                       |
|3784|Asia de Cuba de Springfield                      |asia de cuba de springfield                      |
|2839|Base Of The Springfield Volcano Site             |base of the springfield volcano site             |
|4100|CROSS-SECTION OF UNDERGROUND SPRINGFIELD         |cross-section of underground springfield         |
|1737|Cliff Overlooking Springfield Harbor             |cliff overlooking springfield harbor             |
|2950|DESERT ROAD OUTSIDE SPRINGFIELD                  |desert road outside springfield                  |
|3448|DOWNTOWN SPRINGFIELD STREET                      |downtown springfield street                      |
|288 |DREAMLIKE SUBURBAN SPRINGFIELD STREET            |dreamlike suburban springfield street            |
|449 |Downtown Springfield                             |downtown springfield                             |
|836 |FIELDS AROUND SPRINGFIELD                        |fields around springfield                        |
|2962|FLANDERS' SPRINGFIELD HOUSE                      |flanders springfield house                       |
|2279|FOREST OUTSIDE SPRINGFIELD                       |forest outside springfield                       |
|4386|FUTURISTIC (1970S-STYLE) SPRINGFIELD STREETS     |futuristic springfield streets                   |
|2983|First A. M. E. Church of Springfield             |first a m e church of springfield                |
|131 |First Church of Springfield                      |first church of springfield                      |
|1211|First National Bank of Springfield               |first national bank of springfield               |
|1048|Fort Springfield                                 |fort springfield                                 |
|80  |Grampa's Room at Springfield Retirement Castle   |grampa room at springfield retirement castle     |
|4126|HIGHWAY LEADING TO SPRINGFIELD                   |highway leading to springfield                   |
|1437|HIGHWAY OUT OF SPRINGFIELD                       |highway out of springfield                       |
|3553|Hillside Near Springfield Sign                   |hillside near springfield sign                   |
|3927|Imposing Downtown Springfield Building           |imposing downtown springfield building           |
|1274|Jebediah Springfield Park                        |jebediah springfield park                        |
|4339|LOFTS AT SPRINGFIELD ELEMENTARY                  |lofts at springfield elementary                  |
|250 |Lake Springfield                                 |lake springfield                                 |
|468 |Lower East Side of Springfield                   |lower east side of springfield                   |
|1607|MODEST SPRINGFIELD HOUSE                         |modest springfield house                         |
|544 |Mt. Springfield                                  |mt springfield                                   |
|4418|OUTDOOR SPRINGFIELD SHOPPING MALL                |outdoor springfield shopping mall                |
|4451|OVER SPRINGFIELD                                 |over springfield                                 |
|3143|Old Springfield Mall                             |old springfield mall                             |
|2126|Olde Springfield Arena                           |olde springfield arena                           |
|2124|Olde Springfield Hospital                        |olde springfield hospital                        |
|527 |Olde Springfield Towne                           |olde springfield towne                           |
|1569|Outskirts Of Springfield                         |outskirts of springfield                         |
|3338|PALM SPRINGFIELD                                 |palm springfield                                 |
|4345|PLAYGROUND BEHIND LOFTS AT SPRINGFIELD ELEMENTARY|playground behind lofts at springfield elementary|
|4374|PRIMORDIAL SPRINGFIELD                           |primordial springfield                           |
|1984|Planet Springfield Restaurant                    |planet springfield restaurant                    |
|1756|Port Springfield                                 |port springfield                                 |
|1037|QUIET SPRINGFIELD STREET                         |quiet springfield street                         |
|459 |RANDOM SHOTS OF SPRINGFIELD NUCLEAR POWER PLANT  |random shots of springfield nuclear power plant  |
|3222|ROAD OUTSIDE SPRINGFIELD                         |road outside springfield                         |
|1572|ROAD TO SPRINGFIELD                              |road to springfield                              |
+----+-------------------------------------------------+-------------------------------------------------+
```

## Exercise 2 — Jerusalem quotes

**Task:** Find 20 quotes at locations containing “Jerusalem”, using a JOIN.

**Code:**

```python
q2 = """SELECT loc.name AS location_name, l.raw_text AS quote
FROM lines_table l
JOIN locations_table loc ON try_cast(l.location_id AS BIGINT) = try_cast(loc.id AS BIGINT)
WHERE lower(loc.name) LIKE '%jerusalem%'
  AND l.raw_text IS NOT NULL
ORDER BY l.id
LIMIT 20"""
print(q2)
spark.sql(q2).show(20, truncate=False)
```

**Actual Spark SQL output:**

```text
SELECT loc.name AS location_name, l.raw_text AS quote
FROM lines_table l
JOIN locations_table loc ON try_cast(l.location_id AS BIGINT) = try_cast(loc.id AS BIGINT)
WHERE lower(loc.name) LIKE '%jerusalem%'
  AND l.raw_text IS NOT NULL
ORDER BY l.id
LIMIT 20
+----------------------+------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------+
|location_name         |quote                                                                                                                                                                                     |
+----------------------+------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------+
|JERUSALEM ROYAL PALACE|(JERUSALEM ROYAL PALACE: ext. jerusalem royal palace - plaza - day)                                                                                                                       |
|JERUSALEM ROYAL PALACE|Bart Simpson: I'm bored. Send in my jester.                                                                                                                                               |
|JERUSALEM ROYAL PALACE|Krusty the Clown: Hey, hey, King David! (GOES INTO ROUTINE) Ha, ha, how ya doin'? Now I'm not saying Jezebel's easy, but before she moved to Sodom, it was known for its pottery. (LAUGHS)|
|JERUSALEM ROYAL PALACE|Bart Simpson: What else you got?                                                                                                                                                          |
|JERUSALEM ROYAL PALACE|Krusty the Clown: Ahh... yeah... well, wait a minute, I got somethin' on the Canaanites. (MOAN) They are so stupid.                                                                       |
|JERUSALEM ROYAL PALACE|Methuselah Grampa: (PAINED SOUNDS)                                                                                                                                                        |
|JERUSALEM ROYAL PALACE|Bart Simpson: Methuselah, my oldest friend. Who did this to you?                                                                                                                          |
|JERUSALEM ROYAL PALACE|Methuselah Grampa: (WEAK, PAINED GROAN) It was... Goliath.                                                                                                                                |
|JERUSALEM ROYAL PALACE|Bart Simpson: (PUZZLED) But Goliath is dead. I smote him myself. I smoted him good.                                                                                                       |
|JERUSALEM ROYAL PALACE|Methuselah Grampa: No, it was his son, Goliath Two.                                                                                                                                       |
|JERUSALEM ROYAL PALACE|Bart Simpson: (MELODRAMATIC) Nooo... (THEN, STEELY) Goliath Two is gonna pay. And this time it's biblical.                                                                                |
|Jerusalem             |(Jerusalem: EXT. JERUSALEM - FIELD OF BATTLE)                                                                                                                                             |
|Jerusalem             |Bart Simpson: (COCKY) I'll just give Goliath Two the ol' rock to the head, applause applause, "ya gotta believe in yourself, stay in school," and we're outta here.                       |
|Jerusalem             |Santa's Little Helper: (DOPEY "DAVEY AND GOLIATH" VOICE) I don't know, Davey.                                                                                                             |
|Jerusalem             |Bart Simpson: (ANNOYED) Quiet, you.                                                                                                                                                       |
|Jerusalem             |Santa's Little Helper: Oh, you've gotten pretty fat, Davey...                                                                                                                             |
|Jerusalem             |Goliath/nelson: (OMINOUS) Let's get it on...                                                                                                                                              |
|Jerusalem             |Santa's Little Helper: See ya later, Davey.                                                                                                                                               |
|Jerusalem             |Bart Simpson: You killed my best friend.                                                                                                                                                  |
|Jerusalem             |Crowd: (EXCITED "WOOO")                                                                                                                                                                   |
+----------------------+------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------+
```

## Exercise 3 — Most used locations

**Task:** Find the top 20 locations by number of script lines, using GROUP BY.

**Code:**

```python
q3 = """SELECT loc.name AS location_name, count(*) AS spoken_lines
FROM lines_table l
JOIN locations_table loc ON try_cast(l.location_id AS BIGINT) = try_cast(loc.id AS BIGINT)
GROUP BY loc.id, loc.name
ORDER BY spoken_lines DESC, location_name
LIMIT 20"""
print(q3)
spark.sql(q3).show(20, truncate=False)
```

**Actual Spark SQL output:**

```text
SELECT loc.name AS location_name, count(*) AS spoken_lines
FROM lines_table l
JOIN locations_table loc ON try_cast(l.location_id AS BIGINT) = try_cast(loc.id AS BIGINT)
GROUP BY loc.id, loc.name
ORDER BY spoken_lines DESC, location_name
LIMIT 20
+-------------------------------+------------+
|location_name                  |spoken_lines|
+-------------------------------+------------+
|Simpson Home                   |35059       |
|Springfield Elementary School  |7092        |
|Moe's Tavern                   |4628        |
|Springfield Nuclear Power Plant|3594        |
|Kwik-E-Mart                    |1476        |
|First Church of Springfield    |1416        |
|Simpson Living Room            |1378        |
|Springfield Street             |1334        |
|Springfield                    |1314        |
|Simpson Car                    |1239        |
|Flanders Home                  |1166        |
|Street                         |1124        |
|Springfield Town Hall          |1103        |
|Springfield Retirement Castle  |1049        |
|Burns Manor                    |998         |
|Springfield Mall               |833         |
|Simpson Kitchen                |816         |
|Courtroom                      |813         |
|Bart's Treehouse               |767         |
|Bart's Bedroom                 |766         |
+-------------------------------+------------+
```

## Exercise 4 — Average IMDb rating by season

**Task:** List seasons, episode counts, and average IMDb ratings ordered highest to lowest.

**Code:**

```python
q4 = """SELECT try_cast(season AS INT) AS season,
       count(*) AS episode_count,
       round(avg(try_cast(imdb_rating AS DOUBLE)), 3) AS average_imdb_rating
FROM episodes_table
WHERE try_cast(season AS INT) IS NOT NULL
  AND try_cast(imdb_rating AS DOUBLE) IS NOT NULL
GROUP BY try_cast(season AS INT)
ORDER BY average_imdb_rating DESC, season"""
print(q4)
spark.sql(q4).show(100, truncate=False)
```

**Actual Spark SQL output:**

```text
SELECT try_cast(season AS INT) AS season,
       count(*) AS episode_count,
       round(avg(try_cast(imdb_rating AS DOUBLE)), 3) AS average_imdb_rating
FROM episodes_table
WHERE try_cast(season AS INT) IS NOT NULL
  AND try_cast(imdb_rating AS DOUBLE) IS NOT NULL
GROUP BY try_cast(season AS INT)
ORDER BY average_imdb_rating DESC, season
+------+-------------+-------------------+
|season|episode_count|average_imdb_rating|
+------+-------------+-------------------+
|5     |22           |8.336              |
|7     |25           |8.324              |
|6     |25           |8.312              |
|4     |22           |8.268              |
|8     |25           |8.22               |
|3     |24           |8.154              |
|2     |22           |8.041              |
|9     |25           |7.844              |
|1     |13           |7.808              |
|10    |23           |7.57               |
|12    |21           |7.362              |
|11    |22           |7.291              |
|13    |22           |7.141              |
|14    |22           |7.077              |
|15    |22           |7.045              |
|16    |21           |7.043              |
|18    |22           |7.0                |
|19    |20           |6.935              |
|20    |21           |6.895              |
|17    |22           |6.864              |
|25    |22           |6.832              |
|21    |23           |6.822              |
|23    |22           |6.814              |
|22    |22           |6.805              |
|27    |22           |6.786              |
|24    |22           |6.777              |
|26    |22           |6.705              |
|28    |1            |6.6                |
+------+-------------+-------------------+
```

## Exercise 5 — Original question

**Task:** Which 10 episodes contain the largest number of spoken script lines?

**Code:**

```python
q5 = """SELECT try_cast(episode_id AS INT) AS episode_id,
       count(*) AS spoken_lines
FROM lines_table
WHERE try_cast(episode_id AS INT) IS NOT NULL
GROUP BY try_cast(episode_id AS INT)
ORDER BY spoken_lines DESC, episode_id
LIMIT 10"""
print(q5)
spark.sql(q5).show(10, truncate=False)
```

**Actual Spark SQL output:**

```text
SELECT try_cast(episode_id AS INT) AS episode_id,
       count(*) AS spoken_lines
FROM lines_table
WHERE try_cast(episode_id AS INT) IS NOT NULL
GROUP BY try_cast(episode_id AS INT)
ORDER BY spoken_lines DESC, episode_id
LIMIT 10
+----------+------------+
|episode_id|spoken_lines|
+----------+------------+
|228       |395         |
|1         |377         |
|231       |376         |
|271       |375         |
|28        |367         |
|255       |360         |
|227       |358         |
|25        |356         |
|272       |353         |
|219       |351         |
+----------+------------+
```

## Notes

- All five queries were executed successfully in Jupyter; the outputs above are copied directly from the saved notebook.
- The original `.ipynb` file includes the full executed notebook.
- Counts and results reflect the downloaded Simpsons dataset.
