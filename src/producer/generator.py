import random
from datetime import datetime
from faker import Faker

fake = Faker()

# Predefined categories and products for realistic simulation
CATEGORIES = {
    "Electronics": [
        ("Smartwatch", 149.99),
        ("Bluetooth Headphones", 89.99),
        ("Wireless Charger", 24.99),
        ("LED Monitor", 199.99),
        ("Mechanical Keyboard", 79.99)
    ],
    "Apparel": [
        ("Denim Jacket", 59.99),
        ("Running Shoes", 110.00),
        ("Wool Scarf", 19.99),
        ("Leather Belt", 34.99),
        ("Cotton T-Shirt", 14.99)
    ],
    "Home & Kitchen": [
        ("Air Fryer", 99.99),
        ("Blender", 49.99),
        ("Coffee Maker", 79.99),
        ("Ceramic Mug", 12.99),
        ("Bedside Lamp", 29.99)
    ],
    "Books": [
        ("Sci-Fi Novel", 15.99),
        ("Mystery Thriller", 14.99),
        ("Cooking Guide", 24.99),
        ("Biography", 19.99),
        ("Self-Help Book", 12.99)
    ],
    "Sports & Outdoors": [
        ("Yoga Mat", 29.99),
        ("Dumbbell Set", 45.00),
        ("Water Bottle", 18.99),
        ("Camping Tent", 120.00),
        ("Bicycle Pump", 22.50)
    ]
}

PAYMENT_METHODS = ["Credit Card", "PayPal", "Debit Card", "Apple Pay", "Google Pay"]

def generate_order() -> dict:
    """
    Generates a single fake e-commerce order with realistic product, 
    customer, location, and payment details.
    """
    category = random.choice(list(CATEGORIES.keys()))
    product, price = random.choice(CATEGORIES[category])
    
    # Introduce small variations in price (e.g. discount or dynamic pricing)
    price_variation = round(price * random.uniform(0.9, 1.1), 2)
    quantity = random.choices([1, 2, 3, 4, 5], weights=[60, 20, 10, 7, 3])[0]
    
    order = {
        "order_id": fake.uuid4(),
        "customer_id": f"USR_{fake.random_int(min=1000, max=9999)}",
        "product_name": product,
        "category": category,
        "quantity": quantity,
        "price": price_variation,
        "city": fake.city(),
        "timestamp": datetime.utcnow().isoformat() + "Z"
    }
    
    return order

if __name__ == "__main__":
    # Test generation
    import json
    print("Generating sample orders:")
    for _ in range(3):
        print(json.dumps(generate_order(), indent=2))
