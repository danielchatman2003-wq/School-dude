"""Fair-value math for the Kalshi 15-minute BTC market. Pure functions only:
no API calls, no orders."""

import math


def calculate_distance(btc_price: float, floor_strike: float) -> float:
    """How far BTC is above (+) or below (-) the price to beat, in dollars."""
    return btc_price - floor_strike


def estimate_remaining_move(seconds_left: float, vol_per_sqrt_second: float = 0.8) -> float:
    """Typical BTC move (1 standard deviation, dollars) still possible before the close."""
    return vol_per_sqrt_second * math.sqrt(max(seconds_left, 1))


def fair_yes_probability(btc_price: float, floor_strike: float, seconds_left: float,
                         vol_per_sqrt_second: float = 0.8) -> float:
    """Probability that YES wins (BTC finishes above the strike), clamped to 0.01-0.99."""
    distance = calculate_distance(btc_price, floor_strike)
    remaining_move = estimate_remaining_move(seconds_left, vol_per_sqrt_second)
    z = distance / remaining_move
    p = 0.5 * (1 + math.erf(z / math.sqrt(2)))
    return min(0.99, max(0.01, p))


def fee(price: float) -> float:
    """Kalshi taker fee per contract, in dollars (before Kalshi's round-up to the next cent)."""
    return 0.07 * price * (1 - price)


if __name__ == "__main__":
    strike = 47_000.0      # around tonight's BTC level
    print(f"{'BTC price':>10} {'strike':>9} {'distance':>9} {'secs left':>9} "
          f"{'move left':>9} {'P(YES)':>7} {'fee @P':>7}")
    for btc, secs in [
        (47_000, 900), (47_020, 900), (46_980, 900),
        (47_020, 300), (47_020, 60), (47_020, 10),
        (47_050, 600), (46_950, 600), (47_005, 30), (47_000, 1),
    ]:
        p = fair_yes_probability(btc, strike, secs)
        print(f"{btc:>10,.0f} {strike:>9,.0f} {calculate_distance(btc, strike):>+9.0f} {secs:>9} "
              f"{estimate_remaining_move(secs):>9.2f} {p:>7.3f} {fee(p):>7.4f}")

    print("\nsame position (+$20, 300 s left) at different volatility:")
    for vol in (0.5, 0.8, 1.5, 3.0):
        print(f"  vol {vol:>3} $/sqrt(s): move left {estimate_remaining_move(300, vol):6.2f}  "
              f"P(YES) {fair_yes_probability(47_020, strike, 300, vol):.3f}")
