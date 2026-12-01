CREATE ROLE listings_svc LOGIN PASSWORD 'listings_pw';
CREATE ROLE orders_svc   LOGIN PASSWORD 'orders_pw';

CREATE SCHEMA listings AUTHORIZATION listings_svc;
CREATE SCHEMA orders   AUTHORIZATION orders_svc;

REVOKE ALL ON SCHEMA public FROM PUBLIC;
REVOKE ALL ON DATABASE resale FROM PUBLIC;
GRANT CONNECT ON DATABASE resale TO listings_svc, orders_svc;

ALTER ROLE listings_svc SET search_path = listings;
ALTER ROLE orders_svc   SET search_path = orders;
