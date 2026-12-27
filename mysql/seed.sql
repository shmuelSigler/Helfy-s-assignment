USE shop;

INSERT INTO customers (name, email) VALUES
    ('Alice Taylor', 'alice@example.com'),
    ('David Cohen', 'david@example.com');

INSERT INTO orders (customer_id, amount, status) VALUES
    (1, 49.90, 'paid'),
    (2, 24.50, 'pending');
