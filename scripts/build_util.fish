#!/usr/bin/fish

function clean_dir
    if test (count $argv) -ne 1
        echo "error: clean_dir expects exactly one path" >&2
        return 2
    end

    set root (realpath "$working_dir")
    set requested $argv[1]
    if string match -q -- '/*' "$requested"
        set target (realpath -m "$requested")
    else
        set target (realpath -m "$root/$requested")
    end

    if test -z "$target"; or test "$target" = "$root"; or not string match -q -- "$root/*" "$target"
        echo "error: refusing to clean path outside the repository: $requested" >&2
        return 2
    end
    if test -L "$target"; or test -e "$target" -a ! -d "$target"
        echo "error: clean_dir target must be a real directory: $target" >&2
        return 2
    end

    if test -d "$target"
        echo "remove dir: $target"
        find -P "$target" -depth -delete
    end
    echo "create dir: $target"
    mkdir -p "$target"
end
