"""Constant-space aggTrade pressure, keyed by the current admission policy."""
import math


class DropWindow:
    __slots__ = ('token', 'group', 'generation', 'mean', 'start', 'peak', 'last',
                 'previous', 'count', 'sells', 'total', 'sold', 'first_qty', 'first_sell',
                 'last_qty', 'last_sell', 'prior_stamp', 'prior_qty', 'prior_sell', 'prior_price')

    def __init__(self, policy, group, generation, stamp, price, delay):
        self.token, self.group, self.generation = policy.token, group, generation
        self.mean = delay
        self.start = self.last = stamp
        self.previous = self.peak = price
        self.count = self.sells = 0
        self.total = self.sold = 0.
        self.prior_stamp = stamp-101
        self.last_qty = self.last_sell = None

    def push(self, policy, price, stamp, delay, quantity, buyer_maker):
        # Use exchange T for density so draining a local backlog cannot create a burst.
        if stamp-self.start > 100:
            self.total = self.sold = 0.
            # Carry the same reference prints into price, count and volume.
            # Otherwise a pair 94ms apart could be priced against one another
            # while the density test saw just the second print.
            if stamp-self.prior_stamp <= 100:
                self.start, self.peak = self.prior_stamp, max(self.previous, self.prior_price)
                self.count = 2
                self.sells = int(self.last_sell is True) * (1+int(self.prior_sell is True))
                self.add_qty(self.prior_qty, self.prior_sell)
                self.add_qty(self.last_qty, self.last_sell)
            elif stamp-self.last <= 100:
                self.start, self.peak = self.last, self.previous
                self.count, self.sells = 1, int(self.last_sell is True)
                self.first_qty, self.first_sell = self.last_qty, self.last_sell
            else:
                self.start, self.peak = stamp, price
                self.count = self.sells = 0
        if self.count:
            self.prior_stamp, self.prior_price = self.last, self.previous
            self.prior_qty, self.prior_sell = self.last_qty, self.last_sell
        self.last_qty, self.last_sell = quantity, buyer_maker
        self.last = stamp
        self.previous = price
        if price > self.peak:
            self.peak = price
        self.count += 1
        # The first print only establishes a baseline. Defer its conversion
        # until a second trade arrives within the same burst.
        if self.count == 1:
            self.first_qty = quantity
            self.first_sell = buyer_maker
        else:
            if self.count == 2:
                self.add_qty(self.first_qty, self.first_sell)
            self.add_qty(quantity, buyer_maker)
        self.sells = self.sells+1 if buyer_maker is True else 0
        prior = self.mean
        self.mean += (delay-prior)/32
        if (delay <= 20 or delay <= prior or price > policy.rapid
                or price > self.peak*.9985 or self.count < 2):
            return None
        if price <= self.peak*.99 or (self.count >= 3 and self.sells >= 2
                and self.total > 0 and self.sold >= .7*self.total):
            return (self.token, delay, prior, 1-price/self.peak, self.count, self.sells, self.sold, self.total)
        return None

    def add_qty(self, quantity, buyer_maker):
        if quantity is not None:
            try:
                qty = float(quantity)
            except (ValueError, TypeError, OverflowError):
                qty = 0.
            if qty > 0 and math.isfinite(qty):
                self.total += qty
                if buyer_maker is True:
                    self.sold += qty
