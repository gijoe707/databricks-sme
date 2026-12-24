"""24 labelled support tickets (the evaluation set) and a keyword baseline."""
LABELS = {
    "late_delivery": "The order arrives late or has not arrived",
    "missing_item": "An item is missing, wrong or damaged",
    "refund": "Money back, double payment or a payment that failed",
    "app_problem": "Login, crash, or an error in the app",
}
TICKETS = [
    ("My order is 40 minutes late", "late_delivery"), ("Where is the rider? It said 10 minutes", "late_delivery"),
    ("Still waiting since 7 pm", "late_delivery"), ("Delivery took over an hour", "late_delivery"),
    ("The map shows the rider is not moving", "late_delivery"), ("Order not arrived, guests are here", "late_delivery"),
    ("Eggs were broken", "missing_item"), ("I paid for paneer but it was not in the bag", "missing_item"),
    ("You sent brown bread, I ordered white", "missing_item"), ("One milk packet is missing", "missing_item"),
    ("Bananas are completely black", "missing_item"), ("Only 2 of 3 colas came", "missing_item"),
    ("Charged twice for the same order", "refund"), ("Please refund my cancelled order", "refund"),
    ("UPI payment failed but money is gone", "refund"), ("When do I get my money back?", "refund"),
    ("Refund shows 0 rupees", "refund"), ("Amount debited, order not placed", "refund"),
    ("App crashes when I open the cart", "app_problem"), ("OTP never comes", "app_problem"),
    ("Cannot change my address in the profile", "app_problem"), ("Login says unknown error", "app_problem"),
    ("Search does not show anything", "app_problem"), ("The pay button is grey", "app_problem"),
]


def keyword_baseline(text: str) -> str:
    t = text.lower()
    for label, words in {"refund": ("refund", "charged", "money", "debited"), "app_problem": ("app", "login", "otp", "button", "error"),
                         "missing_item": ("missing", "broken", "not in the bag", "sent"), "late_delivery": ("late", "waiting", "rider", "arrived")}.items():
        if any(w in t for w in words):
            return label
    return "late_delivery"
