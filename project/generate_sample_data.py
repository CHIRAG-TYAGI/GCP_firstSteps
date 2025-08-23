import csv
import json
import random
from datetime import datetime, timedelta
import uuid

def generate_customers(num_customers=100):
    customers = []
    countries = ['USA', 'UK', 'Canada', 'Australia', 'Germany']
    
    for _ in range(num_customers):
        customer = {
            'customer_id': str(uuid.uuid4()),
            'first_name': f'User{_}',
            'last_name': f'LastName{_}',
            'email': f'user{_}@example.com',
            'registration_date': (datetime.now() - timedelta(days=random.randint(1, 365))).isoformat(),
            'country': random.choice(countries)
        }
        customers.append(customer)
    
    with open(os.path.join(sample_data_dir, 'customers.json'), 'w') as f:
        for customer in customers:
            f.write(json.dumps(customer) + '\n')

def generate_products(num_products=50):
    categories = ['Electronics', 'Clothing', 'Books', 'Home & Garden', 'Sports']
    products = []
    
    for i in range(num_products):
        product = {
            'product_id': str(uuid.uuid4()),
            'name': f'Product{i}',
            'category': random.choice(categories),
            'price': round(random.uniform(10, 1000), 2),
            'description': f'Description for Product{i}',
            'stock_quantity': random.randint(0, 100)
        }
        products.append(product)
    
    with open(os.path.join(sample_data_dir, 'products.csv'), 'w', newline='') as f:
        writer = csv.DictWriter(f, fieldnames=products[0].keys())
        writer.writeheader()
        writer.writerows(products)

def generate_orders(num_orders=1000):
    # First generate customers and products to reference
    generate_customers()
    generate_products()
    
    # Load generated customers and products
    customers = []
    with open(os.path.join(sample_data_dir, 'customers.json'), 'r') as f:
        for line in f:
            customers.append(json.loads(line.strip()))
    
    with open(os.path.join(sample_data_dir, 'products.csv'), 'r', newline='') as f:
        products = list(csv.DictReader(f))
    
    orders = []
    order_items = []
    
    for i in range(num_orders):
        # Select a random customer
        customer = random.choice(customers)
        
        # Generate order
        order = {
            'order_id': str(uuid.uuid4()),
            'customer_id': customer['customer_id'],
            'order_date': (datetime.now() - timedelta(days=random.randint(1, 180))).isoformat(),
            'status': random.choice(['Completed', 'Processing', 'Shipped', 'Cancelled']),
            'payment_method': random.choice(['Credit Card', 'PayPal', 'Bank Transfer']),
            'total_amount': 0  # Will be calculated from items
        }
        
        # Generate 1-5 order items
        num_items = random.randint(1, 5)
        order_total = 0
        
        for _ in range(num_items):
            product = random.choice(products)
            quantity = random.randint(1, 3)
            unit_price = float(product['price'])
            
            order_item = {
                'order_item_id': str(uuid.uuid4()),
                'order_id': order['order_id'],
                'product_id': product['product_id'],
                'quantity': quantity,
                'unit_price': unit_price
            }
            
            order_total += quantity * unit_price
            order_items.append(order_item)
        
        order['total_amount'] = round(order_total, 2)
        orders.append(order)
    
    # Save orders to CSV
    with open(os.path.join(sample_data_dir, 'orders.csv'), 'w', newline='') as f:
        writer = csv.DictWriter(f, fieldnames=orders[0].keys())
        writer.writeheader()
        writer.writerows(orders)
    
    # Save order items to CSV
    with open(os.path.join(sample_data_dir, 'order_items.csv'), 'w', newline='') as f:
        writer = csv.DictWriter(f, fieldnames=order_items[0].keys())
        writer.writeheader()
        writer.writerows(order_items)

if __name__ == "__main__":
    # Create sample_data directory
    import os
    script_dir = os.path.dirname(os.path.abspath(__file__))
    sample_data_dir = os.path.join(script_dir, 'sample_data')
    os.makedirs(sample_data_dir, exist_ok=True)
    
    # Generate all sample data
    generate_orders()
