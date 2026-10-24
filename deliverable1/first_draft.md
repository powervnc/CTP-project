# CTPDoneRight

## Statement
This project aspires to analyze historical public transport data to find trends and apply them to the current state of it.

### Motivation 
While public transport timetables are mostly reliable, there are times when they are not. 
When time is of importance, people might want to have a better understanding of the expected arrival of public transport.

### Impact 
This application helps people find out if public transport is going to be late (or if it is going to arrive at all).

### Data sources
- https://cluj-rt-feed.gtfs.ro : Historical and current public transport data comes from this API.

### Diagram 
- preliminary.png

### Team Composition and Responsabilities
- Developers: Lőrincz Adrien-Jenő, Marina Maria-Emiliana, Papp Gellért-Szabolcs 
- First we need to understand the batch and ingestion layers:
  - One preson creates the Data ingestion layer (Emiliana), two other people handle the acquiring (Adrien) and storing (Gellért) of historical data in the batch storage layer
  - Once done, the team creates the outward facing interfaces for these layers
- Continuation: in the following deliverables


