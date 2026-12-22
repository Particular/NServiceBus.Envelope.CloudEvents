#nullable enable

namespace NServiceBus.Envelope.CloudEvents.Tests.TrimmedEndpoint;

using System;
using System.Linq;
using System.Text.RegularExpressions;
using NUnit.Framework;

static partial class PublishWarnings
{
    // Remove the exclusion with the Core alpha that contains https://github.com/Particular/NServiceBus/pull/8115.
    public static void AssertNoWarningsExceptKnownCoreWarnings(string output) =>
        Assert.That(FindWarnings(output).Where(line => !IsKnownCoreWarning(line)), Is.Empty, "The publish emitted IL warnings.");

    public static string[] FindWarnings(string output) => Find(output, WarningCode());

    public static void AssertNoComponentWarnings(string output) =>
        Assert.That(FindComponentWarnings(output), Is.Empty, "NServiceBus.Envelope.CloudEvents emitted trim or Native AOT warnings.");

    public static string[] FindComponentWarnings(string output) => Find(output, ComponentWarning());

    public static string[] FindConsumerWarnings(string output, string projectDirectory, params string[] warningCodes)
    {
        var comparison = projectDirectory.Contains('\\')
            ? StringComparison.OrdinalIgnoreCase : StringComparison.Ordinal;
        var directory = NormalizePath(projectDirectory).TrimEnd('/') + "/";
        return [.. Lines(output).Where(line =>
        {
            var file = WarningFilePath().Match(line);
            var warning = WarningCode().Match(line);
            return file.Success && warning.Success && warningCodes.Contains(warning.Groups["code"].Value, StringComparer.OrdinalIgnoreCase)
                && NormalizePath(file.Groups["path"].Value).StartsWith(directory, comparison);
        }).Distinct()];
    }

    static bool IsKnownCoreWarning(string line) =>
        CoreWarning().IsMatch(line) && WarningCode().Match(line).Groups["code"].Value.Equals("IL2057", StringComparison.OrdinalIgnoreCase);

    static string[] Find(string output, Regex warning) => [.. Lines(output).Where(line => warning.IsMatch(line)).Distinct()];

    static string[] Lines(string output) => output.Split(['\r', '\n'], StringSplitOptions.RemoveEmptyEntries);

    // On macOS the compiler can resolve the /var symlink in a temporary project path.
    static string NormalizePath(string path) =>
        path.StartsWith("/private/var/", StringComparison.Ordinal) ? path["/private".Length..] : path.Replace('\\', '/');

    [GeneratedRegex(@"warning (?<code>IL\d{4}):", RegexOptions.IgnoreCase)]
    private static partial Regex WarningCode();

    [GeneratedRegex(@"^\s*(?<path>.+?)\(\d+(,\d+)*\): ")]
    private static partial Regex WarningFilePath();

    // ILLink can report a Core member without a source location or attribute it to a source package.
    [GeneratedRegex("""
        (?:
            (?:\bNServiceBus\.Core(?:[/\\]|\.dll\b)|fastexpressioncompiler\.internal\.src|particular\.licensing\.sources)
            .*? warning\s IL[23]\d{3}:
          | ^\s* (?:NServiceBus\.|FastExpressionCompiler\.|Particular\.Licensing\.) .*? :\s*
            (?:(?:Trim|AOT)\s analysis\s)? warning\s IL[23]\d{3}:
          | warning\s IL[23]\d{3}: \s* (?:(?:Method|Field|Type)\s+'?)?
            (?:NServiceBus\.|FastExpressionCompiler\.|Particular\.Licensing\.|Assembly\s 'NServiceBus\.Core')
        )
        """, RegexOptions.IgnoreCase | RegexOptions.IgnorePatternWhitespace)]
    private static partial Regex CoreWarning();

    // ILLink can report a component member without a source location, and the checkout directory can share the component's name.
    [GeneratedRegex("""
        (?:
            (?:[/\\]src[/\\]NServiceBus\.Envelope\.CloudEvents[/\\]|\bNServiceBus\.Envelope\.CloudEvents\.dll\b)
            .*? warning\s IL[23]\d{3}:
          | ^\s* NServiceBus\.Envelope\.CloudEvents\. .*? :\s* (?:(?:Trim|AOT)\s analysis\s)? warning\s IL[23]\d{3}:
          | warning\s IL[23]\d{3}: \s* (?:(?:Method|Field|Type)\s+'?)?
            (?:NServiceBus\.Envelope\.CloudEvents\.|Assembly\s 'NServiceBus\.Envelope\.CloudEvents')
        )
        """, RegexOptions.IgnoreCase | RegexOptions.IgnorePatternWhitespace)]
    private static partial Regex ComponentWarning();
}
