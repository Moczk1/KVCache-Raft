#pragma once

#include <atomic>
#include <cstddef>
#include <memory>
#include <mutex>
#include <random>
#include <shared_mutex>
#include <sstream>
#include <stdexcept>
#include <string>
#include <vector>
#include <boost/archive/text_iarchive.hpp>
#include <boost/archive/text_oarchive.hpp>
#include <boost/serialization/string.hpp>
#include <boost/serialization/vector.hpp>

inline constexpr int CON_MAX_LEVEL = 16;
inline constexpr double CON_PROBABILITY = 0.25;

template <typename K, typename V>
class SkipListDump {
public:
    std::vector<K> keyDumpVt_;
    std::vector<V> valDumpVt_;

    template <typename Archive>
    void serialize(Archive& archive, const unsigned int) {
        archive & keyDumpVt_;
        archive & valDumpVt_;
    }
};

template <typename K, typename V>
class ConcurrentSkipList {
public:
    static constexpr int MAX_LEVEL = CON_MAX_LEVEL;

    struct Node {
        K key;
        V value;
        mutable std::shared_mutex value_mutex;
        std::vector<std::atomic<std::shared_ptr<Node>>> next;
        std::atomic<bool> marked{false};

        Node(const K& node_key, const V& node_value, int level)
            : key(node_key),
              value(node_value),
              next(level) {}
    };

    explicit ConcurrentSkipList(int max_level = MAX_LEVEL)
        : max_level_(validate_max_level(max_level)),
          current_max_level_(1),
          size_(0),
          head_(std::make_shared<Node>(K(), V(), max_level_)) {}

    ~ConcurrentSkipList() = default;

    ConcurrentSkipList(const ConcurrentSkipList&) = delete;
    ConcurrentSkipList& operator=(const ConcurrentSkipList&) = delete;

    bool insert(const K& key, const V& value) {
        const int new_level = random_level();

        while (true) {
            std::vector<std::shared_ptr<Node>> predecessors =
                find_predecessors(key);

            std::shared_ptr<Node> successor =
                predecessors[0]->next[0].load(std::memory_order_acquire);
            if (successor != nullptr &&
                !successor->marked.load(std::memory_order_acquire) &&
                successor->key == key) {
                return false;
            }

            auto new_node =
                std::make_shared<Node>(key, value, new_level);

            std::shared_ptr<Node> expected =
                predecessors[0]->next[0].load(std::memory_order_acquire);
            new_node->next[0].store(
                expected, std::memory_order_release);

            if (!predecessors[0]->next[0].compare_exchange_strong(
                    expected,
                    new_node,
                    std::memory_order_acq_rel,
                    std::memory_order_acquire)) {
                continue;
            }

            ++size_;
            increase_max_level(new_level);

            for (int level = 1; level < new_level; ++level) {
                while (true) {
                    predecessors =
                        find_predecessors(key);

                    std::shared_ptr<Node> successor =
                        predecessors[level]->next[level].load(
                            std::memory_order_acquire);

                    new_node->next[level].store(
                        successor, std::memory_order_release);

                    if (predecessors[level]->next[level]
                            .compare_exchange_strong(
                                successor,
                                new_node,
                                std::memory_order_acq_rel,
                                std::memory_order_acquire)) {
                        break;
                    }

                    if (new_node->marked.load(std::memory_order_acquire)) {
                        return true;
                    }
                }
            }
            return true;
        }
    }

    bool erase(const K& key) {
        std::shared_ptr<Node> target = find_exact(key);
        if (target == nullptr) {
            return false;
        }

        bool false_value = false;
        if (!target->marked.compare_exchange_strong(
                false_value,
                true,
                std::memory_order_acq_rel,
                std::memory_order_acquire)) {
            return false;
        }

        const int target_level =
            static_cast<int>(target->next.size());

        for (int level = target_level - 1; level >= 0; --level) {
            while (true) {
                std::vector<std::shared_ptr<Node>> predecessors =
                    find_predecessors(key);

                std::shared_ptr<Node> predecessor =
                    predecessors[level];
                std::shared_ptr<Node> successor =
                    predecessor->next[level].load(
                        std::memory_order_acquire);

                if (successor.get() != target.get()) {
                    break;
                }

                std::shared_ptr<Node> target_successor =
                    target->next[level].load(
                        std::memory_order_acquire);

                if (predecessor->next[level].compare_exchange_strong(
                        successor,
                        target_successor,
                        std::memory_order_acq_rel,
                        std::memory_order_acquire)) {
                    break;
                }
            }
        }

        size_.fetch_sub(1, std::memory_order_acq_rel);
        update_max_level();
        return true;
    }

    bool get(const K& key, V& value) const {
        std::shared_ptr<Node> node = find_exact(key);
        if (node == nullptr) {
            return false;
        }
        std::shared_lock lock(node->value_mutex);
        value = node->value;
        return true;
    }

    bool contains(const K& key) const {
        return find_exact(key) != nullptr;
    }

    int get_random_level() const {
        return random_level();
    }

    std::shared_ptr<Node> create_node(const K& key, const V& value, int level) {
        if (level < 1 || level > max_level_) {
            throw std::invalid_argument("level must be between 1 and max_level");
        }
        return std::make_shared<Node>(key, value, level);
    }

    int insert_element(const K& key, const V& value) {
        return insert(key, value) ? 0 : 1;
    }

    void display_list() const {
        for_each([](const K&, const V&) {});
    }

    bool search_element(const K& key, V& value) const {
        return get(key, value);
    }

    void delete_element(const K& key) {
        erase(key);
    }

    void insert_set_element(K& key, V& value) {
        while (true) {
            std::shared_ptr<Node> node = find_exact(key);
            if (node == nullptr) {
                if (insert(key, value)) {
                    return;
                }
                continue;
            }
            if (node->marked.load(std::memory_order_acquire)) {
                continue;
            }
            std::unique_lock lock(node->value_mutex);
            node->value = value;
            return;
        }
    }

    std::string dump_file() const {
        SkipListDump<K, V> dump;
        for_each([&dump](const K& key, const V& value) {
            dump.keyDumpVt_.push_back(key);
            dump.valDumpVt_.push_back(value);
        });

        std::ostringstream stream;
        boost::archive::text_oarchive archive(stream);
        archive << dump;
        return stream.str();
    }

    void load_file(const std::string& dump_string) {
        if (dump_string.empty()) {
            return;
        }

        std::istringstream stream(dump_string);
        boost::archive::text_iarchive archive(stream);
        SkipListDump<K, V> dump;
        archive >> dump;

        for (std::size_t i = 0; i < dump.keyDumpVt_.size(); ++i) {
            V value =
                i < dump.valDumpVt_.size()
                    ? dump.valDumpVt_[i]
                    : V();
            insert_set_element(dump.keyDumpVt_[i], value);
        }
    }

    void clear() {
        std::vector<std::shared_ptr<Node>> nodes;
        std::shared_ptr<Node> node =
            head_->next[0].load(std::memory_order_acquire);
        while (node != nullptr) {
            nodes.push_back(node);
            node = node->next[0].load(std::memory_order_acquire);
        }
        for (const auto& target : nodes) {
            erase(target->key);
        }
    }

    void clear(Node* target) {
        if (target == nullptr) {
            clear();
            return;
        }
        erase(target->key);
    }

    std::size_t size() const {
        return size_.load(std::memory_order_acquire);
    }

    bool empty() const {
        return size() == 0;
    }

    template <typename Visitor>
    void for_each(Visitor&& visitor) const {
        std::shared_ptr<Node> node =
            head_->next[0].load(std::memory_order_acquire);

        while (node != nullptr) {
            if (!node->marked.load(std::memory_order_acquire)) {
                std::shared_lock lock(node->value_mutex);
                visitor(node->key, node->value);
            }
            node = node->next[0].load(std::memory_order_acquire);
        }
    }

private:
    static int validate_max_level(int max_level) {
        if (max_level < 1) {
            throw std::invalid_argument(
                "max_level must be at least 1");
        }
        return max_level;
    }

    int random_level() const {
        static thread_local std::mt19937_64 random_engine{
            std::random_device{}()};
        std::uniform_real_distribution<double> distribution(
            0.0, 1.0);

        int level = 1;
        while (level < max_level_ &&
               distribution(random_engine) < CON_PROBABILITY) {
            ++level;
        }
        return level;
    }

    std::vector<std::shared_ptr<Node>> find_predecessors(const K& key) const {
        std::vector<std::shared_ptr<Node>> predecessors(
            max_level_, head_);
        std::shared_ptr<Node> current = head_;

        int start_level =
            current_max_level_.load(std::memory_order_acquire) - 1;
        for (int level = start_level; level >= 0; --level) {
            while (true) {
                std::shared_ptr<Node> next =
                    current->next[level].load(
                        std::memory_order_acquire);

                if (next == nullptr) {
                    break;
                }

                if (next->marked.load(std::memory_order_acquire)) {
                    std::shared_ptr<Node> successor =
                        next->next[level].load(
                            std::memory_order_acquire);
                    if (current->next[level].compare_exchange_strong(
                            next,
                            successor,
                            std::memory_order_acq_rel,
                            std::memory_order_acquire)) {
                        continue;
                    }
                    continue;
                }

                if (!(next->key < key)) {
                    break;
                }

                current = next;
            }
            predecessors[level] = current;
        }
        return predecessors;
    }

    std::shared_ptr<Node> find_exact(const K& key) const {
        std::shared_ptr<Node> current = head_;
        int start_level =
            current_max_level_.load(std::memory_order_acquire) - 1;

        for (int level = start_level; level >= 0; --level) {
            while (true) {
                std::shared_ptr<Node> next =
                    current->next[level].load(
                        std::memory_order_acquire);

                if (next == nullptr) {
                    break;
                }

                if (next->marked.load(std::memory_order_acquire)) {
                    std::shared_ptr<Node> successor =
                        next->next[level].load(
                            std::memory_order_acquire);
                    if (!current->next[level].compare_exchange_strong(
                            next,
                            successor,
                            std::memory_order_acq_rel,
                            std::memory_order_acquire)) {
                        continue;
                    }
                    continue;
                }

                if (next->key < key) {
                    current = next;
                    continue;
                }
                break;
            }
        }

        std::shared_ptr<Node> candidate =
            current->next[0].load(std::memory_order_acquire);
        if (candidate != nullptr &&
            !candidate->marked.load(std::memory_order_acquire) &&
            candidate->key == key) {
            return candidate;
        }
        return nullptr;
    }

    void increase_max_level(int new_level) {
        int observed =
            current_max_level_.load(std::memory_order_acquire);
        while (new_level > observed &&
               current_max_level_.compare_exchange_weak(
                   observed,
                   new_level,
                   std::memory_order_acq_rel,
                   std::memory_order_acquire)) {}
    }

    void update_max_level() {
        int observed =
            current_max_level_.load(std::memory_order_acquire);
        while (observed > 1) {
            if (head_->next[observed - 1].load(
                    std::memory_order_acquire) != nullptr) {
                break;
            }
            int next = observed - 1;
            if (current_max_level_.compare_exchange_weak(
                    observed,
                    next,
                    std::memory_order_acq_rel,
                    std::memory_order_acquire)) {
                observed = next;
            }
        }
    }

    int max_level_;
    std::atomic<int> current_max_level_;
    std::atomic<std::size_t> size_;
    std::shared_ptr<Node> head_;
};
