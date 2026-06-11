# ================================================
# generate_data.py - Generate 1 Million Transactions
# Project: Financial Big Data Pipeline
# Author: Ramya | Senior Data Engineer
# ================================================

import pandas as pd
from faker import Faker
import random
from datetime import datetime, timedelta
import os

fake = Faker()
os.makedirs('data', exist_ok=True)

def generate_transactions(num_records=100000):
    print(f"🏦 Generating {num_records:,} financial transactions...")

    banks = ['PNC Bank', 'Bank of America', 'Chase', 
             'Wells Fargo', 'Comerica', 'Citibank']
    
    categories = ['Shopping', 'Food', 'Travel', 
                  'Healthcare', 'Entertainment', 'Transfer']
    
    transactions = []
    start_date = datetime(2024, 1, 1)

    for i in range(num_records):
        # Make ~5% transactions fraudulent
        is_fraud = random.random() < 0.05
        
        amount = round(random.uniform(10000, 50000), 2) \
                 if is_fraud else \
                 round(random.uniform(1, 5000), 2)

        transaction = {
            'transaction_id': f'TXN{i+1:08d}',
            'customer_id':    f'CUST{random.randint(1,10000):06d}',
            'customer_name':  fake.name(),
            'bank':           random.choice(banks),
            'category':       random.choice(categories),
            'amount':         amount,
            'date':           (start_date + timedelta(
                               days=random.randint(0, 365))
                               ).strftime('%Y-%m-%d'),
            'location':       fake.city(),
            'is_fraud':       int(is_fraud),
            'card_type':      random.choice(
                              ['Visa','Mastercard','Amex']),
            'status':         random.choice(
                              ['Completed','Pending','Failed'])
        }
        transactions.append(transaction)

        if (i+1) % 10000 == 0:
            print(f"  ✅ Generated {i+1:,} records...")

    df = pd.DataFrame(transactions)
    df.to_csv('data/transactions.csv', index=False)
    print(f"\n✅ {num_records:,} transactions saved!")
    print(f"📁 File: data/transactions.csv")
    print(f"🚨 Fraud transactions: {df['is_fraud'].sum():,}")
    return df

if __name__ == "__main__":
    generate_transactions(100000)