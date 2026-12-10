import random
from dataclasses import dataclass
from enum import Enum
from typing import Optional


class Role(str, Enum):
    FOLLOWER = "Follower"
    CANDIDATE = "Candidate"
    LEADER = "Leader"


@dataclass
class LogEntry:
    term: int
    command: str


class RaftNode:
    """Спрощена модель вузла Raft (вибори лідера + реплікація логу)."""

    def __init__(self, node_id: int, total_nodes: int):
        self.node_id = node_id
        self.total_nodes = total_nodes
        self.quorum = (total_nodes // 2) + 1

        # Стан вузла
        self.role: Role = Role.FOLLOWER
        self.current_term: int = 0
        self.voted_for: Optional[int] = None
        self.leader_id: Optional[int] = None

        # Журнал команд та індекси комітів
        self.log: list[LogEntry] = []  # 1-базова індексація логічно через len(self.log)
        self.commit_index: int = 0
        self.applied_index: int = 0
        self.state_machine: list[str] = []

        # Таймер виборів (умовні "тіки" симуляції)
        self.election_timeout = self._random_timeout()
        self.ticks_without_heartbeat = 0

    def _random_timeout(self) -> int:
        return random.randint(4, 8)

    def _last_log_info(self) -> tuple[int, int]:
        """Повертає (last_log_index, last_log_term)."""
        if not self.log:
            return 0, 0
        return len(self.log), self.log[-1].term

    def step_down(self, new_term: int) -> None:
        """Перехід у Follower при виявленні старшого Term."""
        self.current_term = new_term
        self.role = Role.FOLLOWER
        self.voted_for = None
        self.ticks_without_heartbeat = 0
        self.election_timeout = self._random_timeout()

    def tick(self, cluster: dict[int, "RaftNode"]) -> None:
        """Один крок часу симуляції для вузла."""
        if self.role == Role.LEADER:
            # Лідер розсилає heartbeat / AppendEntries усім підлеглим
            self.send_append_entries(cluster, entries=[])
            return

        self.ticks_without_heartbeat += 1
        if self.ticks_without_heartbeat >= self.election_timeout:
            self.start_election(cluster)

    def start_election(self, cluster: dict[int, "RaftNode"]) -> None:
        """Кандидат підвищує Term, голосує за себе і збирає кворум."""
        self.current_term += 1
        self.role = Role.CANDIDATE
        self.voted_for = self.node_id
        self.leader_id = None
        self.ticks_without_heartbeat = 0
        self.election_timeout = self._random_timeout()

        votes = 1  # Голос за себе
        last_idx, last_term = self._last_log_info()
        print(
            f"  [Term {self.current_term}] Вузол {self.node_id} став CANDIDATE "
            f"(останній запис: idx={last_idx}, term={last_term})"
        )

        for peer_id, peer in cluster.items():
            if peer_id == self.node_id:
                continue
            granted = peer.request_vote(
                candidate_id=self.node_id,
                term=self.current_term,
                last_log_index=last_idx,
                last_log_term=last_term,
            )
            if granted:
                votes += 1

        if self.role == Role.CANDIDATE and votes >= self.quorum:
            self.role = Role.LEADER
            self.leader_id = self.node_id
            print(
                f"  ★ [Term {self.current_term}] Вузол {self.node_id} обраний LEADER "
                f"({votes}/{self.quorum} голосів)!"
            )
            self.send_append_entries(cluster, entries=[])

    def request_vote(
        self,
        candidate_id: int,
        term: int,
        last_log_index: int,
        last_log_term: int,
    ) -> bool:
        """Обробка запиту голосування з перевіркою актуальності логу (Safety)."""
        if term > self.current_term:
            self.step_down(term)

        if term < self.current_term:
            return False

        my_last_idx, my_last_term = self._last_log_info()
        log_is_up_to_date = (last_log_term, last_log_index) >= (my_last_term, my_last_idx)

        if (self.voted_for is None or self.voted_for == candidate_id) and log_is_up_to_date:
            self.voted_for = candidate_id
            self.ticks_without_heartbeat = 0
            return True

        return False

    def send_append_entries(self, cluster: dict[int, "RaftNode"], entries: list[LogEntry]) -> None:
        """Лідер реплікує записи (або шле heartbeat, якщо entries порожній)."""
        if self.role != Role.LEADER:
            return

        acks = 1  # Враховуємо самого лідера
        for peer_id, peer in cluster.items():
            if peer_id == self.node_id:
                continue
            ok = peer.receive_append_entries(
                leader_id=self.node_id,
                term=self.current_term,
                leader_log=self.log,
            )
            if ok:
                acks += 1

        # Якщо кворум підтвердив поточний довгий лог, оновлюємо commit_index
        if acks >= self.quorum and len(self.log) > self.commit_index:
            self.commit_index = len(self.log)
            self._apply_committed()
            # Оновлюємо commit_index у фоловерів, які синхронізувалися
            for peer_id, peer in cluster.items():
                if peer_id != self.node_id and len(peer.log) == len(self.log):
                    peer.commit_index = max(peer.commit_index, self.commit_index)
                    peer._apply_committed()

    def receive_append_entries(
        self,
        leader_id: int,
        term: int,
        leader_log: list[LogEntry],
    ) -> bool:
        """Фоловер приймає heartbeat або нові записи від лідера."""
        if term < self.current_term:
            return False

        if term > self.current_term or self.role != Role.FOLLOWER:
            self.step_down(term)

        self.leader_id = leader_id
        self.ticks_without_heartbeat = 0

        # Спрощена синхронізація логу з лідером
        self.log = [LogEntry(e.term, e.command) for e in leader_log]
        return True

    def submit_command(self, command: str, cluster: dict[int, "RaftNode"]) -> bool:
        """Клієнт надсилає команду; приймає її лише поточний Leader."""
        if self.role != Role.LEADER:
            print(f"  [Клієнт] Вузол {self.node_id} не є лідером (поточний лідер: {self.leader_id})")
            return False

        self.log.append(LogEntry(term=self.current_term, command=command))
        print(f"  [Leader {self.node_id}] Додав у лог: {command!r} (idx={len(self.log)},