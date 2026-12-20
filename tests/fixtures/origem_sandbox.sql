CREATE SCHEMA bifrost_sintetico;

CREATE TABLE bifrost_sintetico.pedidos (
    id integer PRIMARY KEY,
    valor_centavos integer NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE bifrost_sintetico.tarifas (
    id integer PRIMARY KEY,
    valor_centavos integer NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

INSERT INTO bifrost_sintetico.pedidos (id, valor_centavos)
VALUES (1, 1500), (2, 2700);

INSERT INTO bifrost_sintetico.tarifas (id, valor_centavos)
VALUES (1, 90);
