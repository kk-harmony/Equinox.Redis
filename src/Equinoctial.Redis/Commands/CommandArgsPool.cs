using System;
using System.Buffers;
using System.Collections.Concurrent;

namespace Equinoctial.Redis.Commands;

/// <summary>
/// Pools exact-length <see cref="string"/> command argument arrays for hot paths.
/// Prefers exact-sized bags for lengths 2–4; larger sizes use <see cref="ArrayPool{T}"/>.
/// RESP and cluster routing require <c>args.Length</c> to match the argument count.
/// </summary>
internal static class CommandArgsPool
{
    private static readonly ConcurrentBag<string[]> Size2 = new();
    private static readonly ConcurrentBag<string[]> Size3 = new();
    private static readonly ConcurrentBag<string[]> Size4 = new();

    public static string[] Rent(int length)
    {
        if (length < 1)
            throw new ArgumentOutOfRangeException(nameof(length));

        if (TryTakeExact(length, out var exact))
            return exact!;

        if (length is 2 or 3 or 4)
            return new string[length];

        var rented = ArrayPool<string>.Shared.Rent(length);
        if (rented.Length == length)
            return rented;

        ArrayPool<string>.Shared.Return(rented, clearArray: true);
        return new string[length];
    }

    public static void Return(string[] args)
    {
        if (args == null || args.Length == 0)
            return;

        Array.Clear(args, 0, args.Length);

        if (args.Length is 2 or 3 or 4)
        {
            BagFor(args.Length)?.Add(args);
            return;
        }

        ArrayPool<string>.Shared.Return(args, clearArray: true);
    }

    private static bool TryTakeExact(int length, out string[]? args)
    {
        var bag = BagFor(length);
        if (bag != null && bag.TryTake(out args))
            return true;

        args = null;
        return false;
    }

    private static ConcurrentBag<string[]>? BagFor(int length) => length switch
    {
        2 => Size2,
        3 => Size3,
        4 => Size4,
        _ => null
    };
}
