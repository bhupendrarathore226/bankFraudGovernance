using MortgageFraud.Domain.ValueObjects;
using Microsoft.Extensions.Logging;

namespace MortgageFraud.Application.FraudRules;

public sealed class RealTimeFraudRulesEngine : IRealTimeFraudRulesEngine
{
    // Risk thresholds — symmetric with CombinedRiskScorer
    private const double HighThreshold = 0.7;
    private const double MediumThreshold = 0.3;

    private readonly IEnumerable<IFraudRule> _rules;
    private readonly ILogger<RealTimeFraudRulesEngine> _logger;

    public RealTimeFraudRulesEngine(
        IEnumerable<IFraudRule> rules,
        ILogger<RealTimeFraudRulesEngine> logger)
    {
        _rules = rules;
        _logger = logger;
    }

    public async Task<RulesEngineResult> EvaluateAsync(
        FraudRuleContext context,
        CancellationToken cancellationToken = default)
    {
        var tasks = _rules.Select(rule => EvaluateRuleSafelyAsync(rule, context, cancellationToken));
        var results = await Task.WhenAll(tasks);

        var triggeredRules = results.Where(r => r.Triggered).ToList();

        double normalisedScore;
        if (triggeredRules.Count == 0)
        {
            normalisedScore = 0.0;
        }
        else
        {
            // Weight each rule contribution equally against the total number of rules
            normalisedScore = triggeredRules.Sum(r => r.RiskContribution) / results.Length;
        }

        var riskBand = normalisedScore switch
        {
            > HighThreshold   => RiskBand.High,
            > MediumThreshold => RiskBand.Medium,
            _                 => RiskBand.Low
        };

        _logger.LogInformation(
            "Rules engine completed. TriggeredRules={TriggeredCount}/{TotalCount} NormalisedScore={Score:F4} RiskBand={Band}",
            triggeredRules.Count, results.Length, normalisedScore, riskBand);

        return new RulesEngineResult(riskBand, normalisedScore, triggeredRules.AsReadOnly());
    }

    private async Task<RuleResult> EvaluateRuleSafelyAsync(
        IFraudRule rule,
        FraudRuleContext context,
        CancellationToken cancellationToken)
    {
        try
        {
            return await rule.EvaluateAsync(context, cancellationToken);
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Fraud rule {RuleName} threw an unhandled exception. Treating as non-triggered.", rule.RuleName);
            return new RuleResult(rule.RuleName, Triggered: false, RiskContribution: 0.0,
                Detail: "Rule evaluation failed; skipped.");
        }
    }
}
