#!/bin/bash

API_URL="http://localhost:4567/bitcask"

function view_all {
    timestamp=$(date +%s)
    output_file="${timestamp}.csv"
    # استخدم to_entries لتحويل الـ JSON map لمصفوفة مفتاح-قيمة قبل التفريغ للـ CSV
    curl -s "${API_URL}/all" | jq -r 'to_entries[] | [.key, .value] | @csv' > "$output_file"
    echo "All keys and values saved to $output_file"
}

function view_key {
    key="$1"
    # endpoint الصحيح حسب كود الـ API هو /store/:key
    curl -s "${API_URL}/store/${key}"
}

function perf_test {
    clients=$1
    timestamp=$(date +%s)
    for ((i=1; i<=clients; i++)); do
        (
            output_file="${timestamp}_thread_${i}.csv"
            curl -s "${API_URL}/all" | jq -r 'to_entries[] | [.key, .value] | @csv' > "$output_file"
            echo "Thread $i done, output in $output_file"
        ) &
    done
    wait
}

if [[ "$1" == "--view-all" ]]; then
    view_all
elif [[ "$1" == "--view" ]]; then
    for arg in "$@"; do
        if [[ $arg == --key=* ]]; then
            key="${arg#*=}"
            view_key "$key"
            exit 0
        fi
    done
    echo "Please provide --key=KEY"
    exit 1
elif [[ "$1" == "--perf" ]]; then
    for arg in "$@"; do
        if [[ $arg == --clients=* ]]; then
            clients="${arg#*=}"
            perf_test "$clients"
            exit 0
        fi
    done
    echo "Please provide --clients=NUM"
    exit 1
else
    echo "Usage:"
    echo "./bitcask_client.sh --view-all"
    echo "./bitcask_client.sh --view --key=SOME_KEY"
    echo "./bitcask_client.sh --perf --clients=NUM"
fi
