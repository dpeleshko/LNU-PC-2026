import random
import time
from dataclasses import dataclass
from typing import Optional


@dataclass(order=True)
class ProposalNumber:
    """Унікальний зростаючий номер балоту/пропозиції: (round_num, node_id)."""
    round_num: int
    node_id: int


class Network:
    """Проста симуляція мережі з можливістю втрати повідомлень."""
    def __init__(self, drop_rate: float = 0.0):
        self.drop_rate = drop_rate
        self.nodes: dict[int, "PaxosNode"] = {}

    def register(self, node: "PaxosNode") -> None:
        self.nodes[node.node_id] = node

    def send_prepare(self, sender_id: int, target_id: int, proposal_num: ProposalNumber):
        if random.random() < self.drop_rate:
            print(f"  [Мережа] Втрачено PREPARE {proposal_num} від {sender_id} -> {target_id}")
            return None
        return self.nodes[target_id].on_prepare(proposal_num)

    def send_accept(self, sender_id: int, target_id: int, proposal_num: ProposalNumber, value: str):
        if random.random() < self.drop_rate:
            print(f"  [Мережа] Втрачено ACCEPT {proposal_num}={value!r} від {sender_id} -> {target_id}")
            return False
        return self.nodes[target_id].on_accept(proposal_num, value)

    def broadcast_learn(self, proposal_num: ProposalNumber, value: str) -> None:
        for node in self.nodes.values():
            node.on_learn(proposal_num, value)


class PaxosNode:
    """Вузол кластера, який поєднує ролі Proposer, Acceptor та Learner."""
    def __init__(self, node_id: int, network: Network, total_nodes: int):
        self.node_id = node_id
        self.network = network
        self.quorum = (total_nodes // 2) + 1

        # Стан Acceptor'а
        self.highest_promised: Optional[ProposalNumber] = None
        self.accepted_proposal: Optional[ProposalNumber] = None
        self.accepted_value: Optional[str] = None

        # Стан Proposer'а та Learner'а
        self.current_round = 0
        self.learned_value: Optional[str] = None

    # --- Роль Acceptor ---

    def on_prepare(self, proposal_num: ProposalNumber) -> tuple[bool, Optional[ProposalNumber], Optional[str]]:
        """Фаза 1b: обробка Prepare та видача Promise."""
        if self.highest_promised is None or proposal_num > self.highest_promised:
            self.highest_promised = proposal_num
            return True, self.accepted_proposal, self.accepted_value
        return False, self.accepted_proposal, self.accepted_value

    def on_accept(self, proposal_num: ProposalNumber, value: str) -> bool:
        """Фаза 2b: обробка Accept та фіксація значення."""
        if self.highest_promised is None or proposal_num >= self.highest_promised:
            self.highest_promised = proposal_num
            self.accepted_proposal = proposal_num
            self.accepted_value = value
            return True
        return False

    # --- Роль Learner ---

    def on_learn(self, proposal_num: ProposalNumber, value: str) -> None:
        if self.learned_value is None:
            self.learned_value = value
            print(f"  [Learner {self.node_id}] Зафіксував рішення: {value!r} (раунд {proposal_num})")

    # --- Роль Proposer ---

    def propose(self, desired_value: str, max_attempts: int = 5) -> Optional[str]:
        """Повний цикл узгодження значення через Фазу 1 (Prepare/Promise) та Фазу 2 (Accept)."""
        for attempt in range(1, max_attempts + 1):
            self.current_round += 1
            prop_num = ProposalNumber(round_num=self.current_round, node_id=self.node_id)
            print(f"\n[Proposer {self.node_id}] Спроба #{attempt}: пропонуємо {desired_value!r} з номером {prop_num}")

            # Фаза 1a: Prepare
            promises = []
            highest_seen_prop: Optional[ProposalNumber] = None
            chosen_value = desired_value

            for target_id in self.network.nodes:
                resp = self.network.send_prepare(self.node_id, target_id, prop_num)
                if resp is not None:
                    ok, acc_prop, acc_val = resp
                    if ok:
                        promises.append(target_id)
                        # Якщо хтось із акцепторів уже прийняв значення раніше,
                        # ми зобов'язані обрати значення з найбільшим номером пропозиції.
                        if acc_prop is not None and acc_val is not None:
                            if highest_seen_prop is None or acc_prop > highest_seen_prop:
                                highest_seen_prop = acc_prop
                                chosen_value = acc_val

            if len(promises) < self.quorum:
                print(f"  [Proposer {self.node_id}] Не вистачило Promise ({len(promises)}/{self.quorum}). Повтор...")
                time.sleep(random.uniform(0.05, 0.2))
                continue

            # Фаза 2a: Accept
            accepted_count = 0
            for target_id in promises:
                if self.network.send_accept(self.node_id, target_id, prop_num, chosen_value):
                    accepted_count += 1

            if accepted_count >= self.quorum:
                print(f"  [Proposer {self.node_id}] Консенсус досягнуто! Значення={chosen_value!r} ({accepted_count}/{self.quorum})")
                self.network.broadcast_learn(prop_num, chosen_value)
                return chosen_value

            print(f"  [Proposer {self.node_id}] Не вистачило Accept ({accepted_count}/{self.quorum}). Повтор...")
            time.sleep(random.uniform(0.05, 0.2))

        print(f"[Proposer {self.node_id}] Не вдалося досягти консенсусу за {max_attempts} спроб.")
        return None


def main() -> None:
    random.seed(42)
    net = Network(drop_rate=0.2)  # 20% ймовірність втрати повідомлень у мережі
    num_nodes = 5  # Кворум = 3 вузли

    nodes = [PaxosNode(node_id=i, network=net, total_nodes=num_nodes) for i in range(1, num_nodes + 1)]
    for node in nodes:
        net.register(node)

    # Вузол 1 пропонує "Leader-A", а потім вузол 2 намагається запропонувати "Leader-B"
    nodes[0].propose("Leader-A")
    nodes[1].propose("Leader-B")

    print("\n--- Підсумковий стан усіх вузлів ---")
    for node in nodes:
        print(f"Вузол {node.node_id}: learned_value={node.learned_value!r}, accepted_value={node.accepted_value!r}")


if __name__ == "__main__":
    main()