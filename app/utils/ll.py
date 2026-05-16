import typing


class Node:
    def __init__(self, key: str, val: typing.dict, *args, **kwargs):
        self.key = key
        self.val = val
        self.prv = None
        self.nxt = None

    def __repr__(self):
        return f"Node({self.key=}, {self.val=})"


class LL:
    def __init__(self):
        self.head = None
        self.tail = None

    def __repr__(self):
        curr = self.head
        parts = []
        while curr:
            parts.append(repr(curr))
            curr = curr.nxt
        return " <-> ".join(parts) if parts else "Empty"

    def insert(self, key: str, val: dict):
        new = Node(key, val)

        # Case 0: empty list
        if not self.head:
            self.head = self.tail = new
            return

        curr = self.head

        # Find insertion point
        while curr and curr.key < key:
            curr = curr.nxt

        # Case 1: insert at head
        if curr is self.head:
            new.nxt = self.head
            self.head.prv = new
            self.head = new
            return

        # Case 2: insert at tail
        if curr is None:
            self.tail.nxt = new
            new.prv = self.tail
            self.tail = new
            return

        # Case 3: insert in middle
        prev = curr.prv
        prev.nxt = new
        new.prv = prev
        new.nxt = curr
        curr.prv = new


def test_ll():
    ll = LL()
    ll.insert(2, {2: 2})
    print(ll)
    ll.insert(1, {1: 1})
    print(ll)
    ll.insert(4, {4: 4})
    print(ll)
    ll.insert(0, {0: 0})
    print(ll)
    ll.insert(3, {3: 3})
    print(ll)
