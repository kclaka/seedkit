CREATE TABLE users (id INTEGER PRIMARY KEY,
  name TEXT NOT NULL, email TEXT NOT NULL UNIQUE);
CREATE TABLE orders (id INTEGER PRIMARY KEY,
  user_id INTEGER NOT NULL REFERENCES users(id),
  status TEXT NOT NULL
    CHECK (status IN ('paid', 'pending', 'shipped')),
  total DECIMAL(8,2) NOT NULL
    CHECK (total BETWEEN 5 AND 999));
