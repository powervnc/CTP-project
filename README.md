# CTPDoneRight

> This repository is a copy of my development branch from the original
> collaborative university project, created to showcase my individual
> contributions. The project was developed as part of the Big Data
> Processing and Applications course at Babeș-Bolyai University.

## Our Goal

CTPDoneRight aims to analyze historical public transportation data,
identify patterns and apply them to real-time conditions to improve
arrival time predictions in Cluj-Napoca.

While public transport timetables are generally reliable, delays and
unexpected disruptions can occur. The application aims to help passengers
better estimate when their vehicle will arrive and identify potential delays.

## My Contributions

My work focused primarily on the data engineering, batch processing
and machine learning components of the project.

- **Data ingestion:** Developed components for collecting GTFS-Realtime
  data and publishing it to Apache Kafka.
- **Data integration:** Combined static GTFS datasets with real-time
  vehicle positions and trip updates.
- **Batch processing:** Implemented data processing pipelines using
  PySpark and Delta Lake.
- **Data preprocessing:** Cleaned, transformed and enriched historical
  public transportation data.
- **Feature engineering:** Extracted temporal, geographical and vehicle-related
  features, including speed, arrival delays and data freshness.
- **Training dataset preparation:** Matched historical arrival predictions
  with observed arrival times to construct supervised learning datasets.
- **Machine learning:** Developed a Spark ML pipeline to predict arrival
  time errors and improve existing ETA estimates.
- **Model evaluation:** Evaluated model performance using MAE and RMSE,
  comparing predictions against the original ETA baseline.
- **Exploratory data analysis:** Investigated historical delay patterns
  and prediction errors using Jupyter notebooks and visualizations.

## Technologies Used

- Python
- Apache Kafka
- Apache Spark (PySpark and Spark ML)
- Delta Lake
- GTFS and GTFS-Realtime
- Docker
- Jupyter Notebook

## Project Members

- Lőrincz Adrien-Jenő
- Marina Maria-Emiliana (myself)
- Papp Gellért-Szabolcs

## Disclaimer

This repository represents a snapshot of my development branch and
may differ from the final integrated version of the project. All team
members retain credit for their respective contributions.
