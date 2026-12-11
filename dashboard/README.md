# LMNH dashboards

Two Tableau dashboards for the Liverpool Museum of Natural History (LMNH). They read the kiosk data that the streaming pipeline stores in the museum's PostgreSQL database (AWS RDS).

**Published dashboards:** <PASTE YOUR TABLEAU CLOUD LINK HERE> (opening it needs a login for the training Tableau Cloud site, so screenshots are included below).

## Who each dashboard is for

| Dashboard | Stakeholder | Question it answers |
|---|---|---|
| Exhibition ratings | Angela Millay (exhibitions) | How do visitors rate each exhibition, and is that changing? |
| Visitor safety | Rita Pelkman (security) | Where and when do visitors ask for help, and where do emergencies happen? |

## Exhibition ratings

![Exhibition ratings](exhibition_ratings.png)

- **Average rating over time**: one line per exhibition (0 = worst, 4 = best).
- **Average rating by exhibition**: ranked bars, with the average on each bar.
- **Number of ratings per exhibition**: shows how many ratings each average is based on.
- **How visitors rated each exhibition**: share of each rating (Terrible to Amazing) per exhibition.

## Visitor safety

![Visitor safety](visitor_safety.png)

- **Totals**: assistance requests, emergencies, and the time of the latest press recorded.
- **Presses by exhibition** and **by hour of day**: assistance and emergency requests, each on its own scale because emergencies are much rarer.
- **Emergencies: where and when**: a list of each emergency with its floor, exhibition and time.

## Interactivity

Both dashboards have filters (date range and exhibition). Clicking an exhibition in one chart filters the other charts on the same dashboard.

## Where the data comes from

- **Connection:** a live connection from Tableau Cloud to the museum PostgreSQL database on AWS RDS (port 5432, database `museum`). There is no extract, so the dashboards show whatever is in the database when they are opened.
- **Login:** a PostgreSQL user with `SELECT` permission. The password is stored by Tableau Cloud when the workbook is published. It is never stored in this repo.
- **Query:** `presses.sql` is the one custom SQL query behind every chart. It joins the rating and request tables to the exhibition and floor tables, and gives one row per button press:

| Column | Meaning |
|---|---|
| `kind` | `Rating`, `Assistance` or `Emergency` |
| `exhibition_name`, `floor_name` | where the press happened |
| `rating_value`, `rating_label` | the rating (empty for requests) |
| `event_time` | when it happened, in London time |

- **Tables used:** `rating_interaction`, `request_interaction`, `exhibition`, `floor`, `rating`, `request`.
- **Opening hours:** the query keeps only presses between 08:45 and 18:15, the same rule the pipeline uses.
- **Calculated field:** `Hour of day` = `DATEPART('hour',[event_time])`, used for the by-hour chart.

## Keeping it up to date

The dashboards update when they are reloaded (use the refresh button in Tableau). New data only arrives while the pipeline is running on the EC2 server (see `../streaming_pipeline/README.md`). If the "latest press recorded" time stops moving during opening hours, check that the pipeline is still running.

## Rebuilding the dashboards

1. In Tableau Cloud, create a new workbook and connect to **PostgreSQL** (server, port 5432, database `museum`, a read login).
2. Choose **New Custom SQL**, paste in `presses.sql`, and keep the connection **Live**.
3. Build each chart as a sheet, then combine the sheets on two dashboards.

## Files in this folder

| File | What it is |
|---|---|
| `presses.sql` | the custom SQL query used as the data source |
| `exhibition_ratings.png`, `visitor_safety.png` | screenshots of the two dashboards |
| `README.md` | this file |

## Known limits

- The data covers only a few days, so the trend lines are short. The first and latest days are partial.
- An exhibition with no presses does not appear on the charts.
- The database accepts connections from anywhere, because Tableau Cloud connects from its own servers. A production version would restrict this.