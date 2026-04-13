using System.Text.Json;
using MediatR;
using MortgageFraud.Application.Abstractions;
using MortgageFraud.Application.FraudRules;
using MortgageFraud.Application.Scoring;
using MortgageFraud.Domain.Entities;
using Microsoft.Extensions.Logging;

namespace MortgageFraud.Application.Commands;

public sealed class SubmitMortgageApplicationCommandHandler
    : IRequestHandler<SubmitMortgageApplicationCommand, SubmitMortgageApplicationResult>
{
    private readonly IMortgageApplicationRepository _applicationRepository;
    private readonly IOutboxRepository _outboxRepository;
    private readonly IFraudDecisionRepository _fraudDecisionRepository;
    private readonly IAuditTrailRepository _auditTrailRepository;
    private readonly IRealTimeFraudRulesEngine _rulesEngine;
    private readonly ICombinedRiskScorer _scorer;
    private readonly IFraudScoreCache _cache;
    private readonly IUnitOfWork _unitOfWork;
    private readonly ILogger<SubmitMortgageApplicationCommandHandler> _logger;

    public SubmitMortgageApplicationCommandHandler(
        IMortgageApplicationRepository applicationRepository,
        IOutboxRepository outboxRepository,
        IFraudDecisionRepository fraudDecisionRepository,
        IAuditTrailRepository auditTrailRepository,
        IRealTimeFraudRulesEngine rulesEngine,
        ICombinedRiskScorer scorer,
        IFraudScoreCache cache,
        IUnitOfWork unitOfWork,
        ILogger<SubmitMortgageApplicationCommandHandler> logger)
    {
        _applicationRepository = applicationRepository;
        _outboxRepository = outboxRepository;
        _fraudDecisionRepository = fraudDecisionRepository;
        _auditTrailRepository = auditTrailRepository;
        _rulesEngine = rulesEngine;
        _scorer = scorer;
        _cache = cache;
        _unitOfWork = unitOfWork;
        _logger = logger;
    }

    public async Task<SubmitMortgageApplicationResult> Handle(
        SubmitMortgageApplicationCommand command,
        CancellationToken cancellationToken)
    {
        // ── Step 1: Build domain entity (validation is performed by the MediatR pipeline ValidationBehaviour) ──
        var application = MortgageFraud.Domain.Entities.MortgageApplication.Create(
            command.ApplicantId,
            command.SsnHash,
            command.FullName,
            command.Income,
            command.PropertyAddress,
            command.LoanAmount,
            command.SubmissionTimestamp,
            command.GeoLocation);

        // ── Step 2: Run real-time fraud rules ──
        var ruleContext = new FraudRuleContext(
            command.SsnHash,
            command.PropertyAddress,
            command.Income,
            command.LoanAmount,
            command.GeoLocation,
            command.SubmissionTimestamp);

        var rulesResult = await _rulesEngine.EvaluateAsync(ruleContext, cancellationToken);

        // ── Step 3: Check Redis for cached ML fraud score (on miss → null; do NOT call Databricks synchronously) ──
        double? mlScore = null;
        try
        {
            mlScore = await _cache.GetMlScoreAsync(command.SsnHash, cancellationToken);
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "Redis cache unavailable for ML score lookup. Proceeding without ML score.");
        }

        // ── Step 4: Compute combined decision ──
        var decision = _scorer.Score(rulesResult, mlScore);
        application.ApplyFraudDecision(decision.RiskBand);

        // ── Step 5: Persist MortgageApplication + FraudDecisionRecord + OutboxMessage in one transaction ──
        var fraudRecord = FraudDecisionRecord.Create(application.Id, decision);

        var integrationEvent = new
        {
            ApplicationId = application.Id,
            ApplicantId = command.ApplicantId,
            RiskBand = decision.RiskBand.ToString(),
            FinalScore = decision.FinalScore,
            RequiresManualReview = decision.RequiresManualReview,
            IsMlScorePending = decision.IsMlScorePending,
            TriggeredRules = rulesResult.TriggeredRules.Select(r => r.RuleName).ToArray(),
            OccurredAt = DateTime.UtcNow
        };

        var outboxMessage = OutboxMessage.Create(
            "MortgageApplicationProcessed",
            JsonSerializer.Serialize(integrationEvent));

        await _applicationRepository.AddAsync(application, cancellationToken);
        await _fraudDecisionRepository.AddAsync(fraudRecord, cancellationToken);
        await _outboxRepository.AddAsync(outboxMessage, cancellationToken);

        // EF Core wraps all pending changes in a single transaction
        await _unitOfWork.SaveChangesAsync(cancellationToken);

        // ── Audit trail is written outside the main transaction (best-effort) ──
        await WriteAuditEntryAsync(application.Id, rulesResult, decision, mlScore, cancellationToken);

        _logger.LogInformation(
            "Application {ApplicationId} processed. RiskBand={Band} FinalScore={Score:F4} RequiresReview={Review}",
            application.Id, decision.RiskBand, decision.FinalScore, decision.RequiresManualReview);

        return new SubmitMortgageApplicationResult(application.Id, decision);
    }

    private async Task WriteAuditEntryAsync(
        Guid applicationId,
        Domain.ValueObjects.RulesEngineResult rulesResult,
        Domain.ValueObjects.FraudDecision decision,
        double? mlScore,
        CancellationToken cancellationToken)
    {
        try
        {
            var auditData = JsonSerializer.Serialize(new
            {
                RulesScore = rulesResult.NormalisedScore,
                MlScore = mlScore,
                FinalScore = decision.FinalScore,
                RiskBand = decision.RiskBand.ToString(),
                TriggeredRules = rulesResult.TriggeredRules.Select(r => new { r.RuleName, r.RiskContribution, r.Detail })
            });

            var entry = AuditTrailEntry.Create(
                applicationId,
                "FraudEvaluationCompleted",
                auditData,
                actor: "System.FraudEvaluationPipeline");

            await _auditTrailRepository.AddAsync(entry, cancellationToken);
            await _unitOfWork.SaveChangesAsync(cancellationToken);
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "Failed to write audit trail entry for application {ApplicationId}.", applicationId);
        }
    }
}
