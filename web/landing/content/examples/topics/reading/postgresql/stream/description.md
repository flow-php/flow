`from_pgsql_stream()` sends the plain query and receives the rows in chunks of 1,000: the query gets the
same plan as a plain `SELECT`, parallel included, and client memory holds one chunk. The stream holds its
client while it reads, so a loader that writes to PostgreSQL needs a second client.
