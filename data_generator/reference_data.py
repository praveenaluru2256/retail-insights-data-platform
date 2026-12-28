# Copyright (c) 2026 Praveen Aluru. All rights reserved. View only – see LICENSE.
"""Static reference lists used to make generated data look realistic."""

FIRST_NAMES = [
    "James", "Mary", "Robert", "Patricia", "John", "Jennifer", "Michael", "Linda", "David", "Elizabeth",
    "William", "Barbara", "Richard", "Susan", "Joseph", "Jessica", "Thomas", "Sarah", "Charles", "Karen",
    "Christopher", "Lisa", "Daniel", "Nancy", "Matthew", "Betty", "Anthony", "Sandra", "Mark", "Margaret",
    "Donald", "Ashley", "Steven", "Kimberly", "Andrew", "Emily", "Paul", "Donna", "Joshua", "Michelle",
    "Kevin", "Carol", "Brian", "Amanda", "George", "Melissa", "Timothy", "Deborah", "Ravi", "Priya",
    "Arjun", "Ananya", "Wei", "Mei", "Carlos", "Sofia", "Luis", "Camila", "Omar", "Fatima",
]

LAST_NAMES = [
    "Smith", "Johnson", "Williams", "Brown", "Jones", "Garcia", "Miller", "Davis", "Rodriguez", "Martinez",
    "Hernandez", "Lopez", "Gonzalez", "Wilson", "Anderson", "Thomas", "Taylor", "Moore", "Jackson", "Martin",
    "Lee", "Perez", "Thompson", "White", "Harris", "Sanchez", "Clark", "Ramirez", "Lewis", "Robinson",
    "Walker", "Young", "Allen", "King", "Wright", "Scott", "Torres", "Nguyen", "Hill", "Flores",
    "Patel", "Reddy", "Kumar", "Shah", "Chen", "Wang", "Kim", "Park", "Singh", "Ali",
]

# (city, state, zip prefix, region)
CITIES = [
    ("Dallas", "TX", "752", "South"), ("Houston", "TX", "770", "South"), ("Austin", "TX", "787", "South"),
    ("San Antonio", "TX", "782", "South"), ("Chicago", "IL", "606", "Midwest"), ("Naperville", "IL", "605", "Midwest"),
    ("Columbus", "OH", "432", "Midwest"), ("Detroit", "MI", "482", "Midwest"), ("Minneapolis", "MN", "554", "Midwest"),
    ("New York", "NY", "100", "Northeast"), ("Brooklyn", "NY", "112", "Northeast"), ("Boston", "MA", "021", "Northeast"),
    ("Philadelphia", "PA", "191", "Northeast"), ("Newark", "NJ", "071", "Northeast"), ("Atlanta", "GA", "303", "South"),
    ("Miami", "FL", "331", "South"), ("Orlando", "FL", "328", "South"), ("Charlotte", "NC", "282", "South"),
    ("Nashville", "TN", "372", "South"), ("Denver", "CO", "802", "West"), ("Phoenix", "AZ", "850", "West"),
    ("Las Vegas", "NV", "891", "West"), ("Seattle", "WA", "981", "West"), ("Portland", "OR", "972", "West"),
    ("San Francisco", "CA", "941", "West"), ("Los Angeles", "CA", "900", "West"), ("San Diego", "CA", "921", "West"),
    ("Salt Lake City", "UT", "841", "West"),
]

STREET_NAMES = [
    "Main St", "Oak Ave", "Maple Dr", "Cedar Ln", "Pine St", "Elm St", "Lake View Rd", "Park Ave",
    "Washington Blvd", "Sunset Blvd", "Hillcrest Dr", "River Rd", "Church St", "Highland Ave", "Mill Rd",
]

EMAIL_DOMAINS = ["gmail.com", "yahoo.com", "outlook.com", "icloud.com", "hotmail.com"]

# category -> (subcategories, brands, (min_price, max_price))
CATEGORIES = {
    "Electronics": (["Headphones", "Smart Watches", "Chargers", "Speakers", "Tablets"],
                    ["Voltix", "Sonara", "Pulse", "Nexa"], (15, 650)),
    "Home & Kitchen": (["Cookware", "Small Appliances", "Bedding", "Storage", "Decor"],
                       ["HomeNest", "Culina", "Dwell", "Aster"], (8, 280)),
    "Apparel": (["Men's Tops", "Women's Tops", "Jeans", "Outerwear", "Activewear"],
                ["Northline", "Urbanly", "Kora", "Fieldstone"], (12, 180)),
    "Grocery": (["Snacks", "Beverages", "Pantry", "Breakfast", "Organic"],
                ["FreshFarm", "Daily Harvest", "GoodGrain", "Orchard"], (2, 35)),
    "Beauty": (["Skincare", "Haircare", "Makeup", "Fragrance", "Bath & Body"],
               ["Lumi", "Verde", "Glow Co", "Pure Petal"], (5, 120)),
    "Sports & Outdoors": (["Fitness", "Camping", "Cycling", "Team Sports", "Water Sports"],
                          ["Summit", "Stride", "Trailhead", "Apex"], (10, 450)),
    "Toys": (["Building Sets", "Dolls", "Puzzles", "Outdoor Play", "Educational"],
             ["PlayWorks", "Brightkid", "Tinker", "Joyful"], (6, 140)),
}

PRODUCT_ADJECTIVES = ["Classic", "Pro", "Essential", "Premium", "Eco", "Ultra", "Compact", "Deluxe", "Smart", "Everyday"]

SUPPLIER_PREFIXES = [
    "Global", "Prime", "United", "Pacific", "Atlantic", "Summit", "Northern", "Golden", "Apex", "Evergreen",
    "Pioneer", "Liberty", "Crown", "Silverline", "Bluewater", "Redwood", "Keystone", "Horizon", "Sterling", "Cardinal",
]
SUPPLIER_SUFFIXES = ["Supply Co", "Distributors", "Wholesale", "Trading", "Manufacturing", "Imports", "Goods Inc"]
SUPPLIER_COUNTRIES = [("USA", 0.55), ("China", 0.15), ("Mexico", 0.10), ("Vietnam", 0.08), ("India", 0.07), ("Canada", 0.05)]

STORE_TYPES = ["Flagship", "Standard", "Standard", "Standard", "Outlet"]

CHANNELS_STORE = "STORE"
CHANNELS_ONLINE = ["ONLINE", "MOBILE"]

PAYMENT_METHODS = [("CARD", 0.55), ("APPLE_PAY", 0.15), ("PAYPAL", 0.12), ("CASH", 0.10), ("GIFT_CARD", 0.08)]

RETURN_REASONS = [
    "Damaged on arrival", "Wrong size", "Not as described", "Changed mind",
    "Better price elsewhere", "Defective", "Arrived late", "Wrong item shipped",
]

PROMOTION_THEMES = [
    "Winter Clearance", "Valentine's Special", "Spring Refresh", "Easter Deals", "Mother's Day",
    "Memorial Day Sale", "Father's Day", "Summer Kickoff", "Fourth of July", "Back to School",
    "Labor Day Sale", "Fall Favorites", "Halloween", "Black Friday", "Cyber Monday", "Holiday Gifts",
]
