CREATE TABLE schema_contracts (
    contract TEXT PRIMARY KEY, state TEXT NOT NULL CHECK(state IN ('draft','sealed'))
);
CREATE TABLE schema_views (
    contract TEXT NOT NULL REFERENCES schema_contracts(contract), view TEXT NOT NULL,
    PRIMARY KEY(contract, view)
);
CREATE TABLE schema_bindings (
    contract TEXT NOT NULL, view TEXT NOT NULL, slot TEXT NOT NULL, binding TEXT NOT NULL,
    PRIMARY KEY(contract, view, slot), FOREIGN KEY(contract, view) REFERENCES schema_views(contract,view)
);
CREATE TABLE objects (
    object_id TEXT PRIMARY KEY, contract TEXT NOT NULL REFERENCES schema_contracts(contract), revision INTEGER NOT NULL
);
CREATE TABLE field_values (
    object_id TEXT NOT NULL REFERENCES objects(object_id), path TEXT NOT NULL, value TEXT NOT NULL,
    PRIMARY KEY(object_id,path)
);
CREATE TABLE field_claims (
    object_id TEXT NOT NULL, path TEXT NOT NULL, manager TEXT NOT NULL,
    PRIMARY KEY(object_id,path,manager),
    FOREIGN KEY(object_id,path) REFERENCES field_values(object_id,path) ON DELETE CASCADE
);
CREATE TABLE apply_attempts (
    attempt TEXT PRIMARY KEY, object_id TEXT NOT NULL REFERENCES objects(object_id),
    manager TEXT NOT NULL, base INTEGER NOT NULL, outcome TEXT NOT NULL
);
CREATE TABLE transfer_plans (
    plan TEXT PRIMARY KEY, object_id TEXT NOT NULL REFERENCES objects(object_id),
    recipient TEXT NOT NULL, mode TEXT NOT NULL, base INTEGER NOT NULL, state TEXT NOT NULL
);
CREATE TABLE transfer_authorizations (
    plan TEXT NOT NULL REFERENCES transfer_plans(plan), path TEXT NOT NULL, donor TEXT NOT NULL,
    approved INTEGER NOT NULL CHECK(approved IN (0,1)), PRIMARY KEY(plan,path,donor)
);
CREATE TABLE publication_channels (
    channel TEXT PRIMARY KEY, object_id TEXT NOT NULL REFERENCES objects(object_id),
    gate_manager TEXT NOT NULL, gate_path TEXT NOT NULL, serial INTEGER NOT NULL
);
CREATE TABLE releases (
    channel TEXT NOT NULL REFERENCES publication_channels(channel), serial INTEGER NOT NULL,
    revision INTEGER NOT NULL, content TEXT NOT NULL, PRIMARY KEY(channel,serial), UNIQUE(channel,revision)
);
CREATE TABLE subscriptions (
    channel TEXT NOT NULL REFERENCES publication_channels(channel), consumer TEXT NOT NULL,
    cursor INTEGER NOT NULL, PRIMARY KEY(channel,consumer)
);
CREATE TABLE deliveries (
    channel TEXT NOT NULL, consumer TEXT NOT NULL, serial INTEGER NOT NULL, content TEXT NOT NULL,
    PRIMARY KEY(channel,consumer,serial), FOREIGN KEY(channel,consumer) REFERENCES subscriptions(channel,consumer),
    FOREIGN KEY(channel,serial) REFERENCES releases(channel,serial)
);
CREATE TABLE release_pairings (
    channel TEXT NOT NULL, serial INTEGER NOT NULL,
    route_channel TEXT NOT NULL REFERENCES publication_channels(channel),
    field TEXT NOT NULL, allowed TEXT NOT NULL,
    PRIMARY KEY(channel,serial), FOREIGN KEY(channel,serial) REFERENCES releases(channel,serial)
);
CREATE TABLE pairing_ranges (
    channel TEXT NOT NULL, serial INTEGER NOT NULL, route_serial INTEGER NOT NULL,
    PRIMARY KEY(channel,serial,route_serial),
    FOREIGN KEY(channel,serial) REFERENCES release_pairings(channel,serial)
);
CREATE TABLE pair_subscriptions (
    frontend TEXT NOT NULL, consumer TEXT NOT NULL, route TEXT NOT NULL,
    PRIMARY KEY(frontend,consumer), UNIQUE(route,consumer),
    FOREIGN KEY(frontend,consumer) REFERENCES subscriptions(channel,consumer),
    FOREIGN KEY(route,consumer) REFERENCES subscriptions(channel,consumer)
);
CREATE TABLE pair_skips (
    channel TEXT NOT NULL, consumer TEXT NOT NULL, serial INTEGER NOT NULL, reason TEXT NOT NULL,
    PRIMARY KEY(channel,consumer,serial),
    FOREIGN KEY(channel,consumer) REFERENCES subscriptions(channel,consumer),
    FOREIGN KEY(channel,serial) REFERENCES releases(channel,serial)
);
