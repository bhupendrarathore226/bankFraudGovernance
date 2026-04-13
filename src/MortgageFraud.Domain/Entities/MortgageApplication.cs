using MortgageFraud.Domain.DomainEvents;
using MortgageFraud.Domain.ValueObjects;

namespace MortgageFraud.Domain.Entities;

public sealed class MortgageApplication
{
    private readonly List<IDomainEvent> _domainEvents = new();

    public Guid Id { get; private set; }
    public string ApplicantId { get; private set; } = default!;

    /// <summary>HMAC-SHA256 hex digest of the raw SSN. Raw SSN is never stored.</summary>
    public string SsnHash { get; private set; } = default!;

    public string FullName { get; private set; } = default!;
    public decimal Income { get; private set; }
    public string PropertyAddress { get; private set; } = default!;
    public decimal LoanAmount { get; private set; }
    public DateTime SubmissionTimestamp { get; private set; }
    public GeoLocation GeoLocation { get; private set; } = default!;
    public ApplicationStatus Status { get; private set; }
    public DateTime CreatedAt { get; private set; }
    public DateTime? UpdatedAt { get; private set; }

    public IReadOnlyCollection<IDomainEvent> DomainEvents => _domainEvents.AsReadOnly();

    // Required by EF Core
    private MortgageApplication() { }

    public static MortgageApplication Create(
        string applicantId,
        string ssnHash,
        string fullName,
        decimal income,
        string propertyAddress,
        decimal loanAmount,
        DateTime submissionTimestamp,
        GeoLocation geoLocation)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(applicantId);
        ArgumentException.ThrowIfNullOrWhiteSpace(ssnHash);
        ArgumentException.ThrowIfNullOrWhiteSpace(fullName);
        ArgumentException.ThrowIfNullOrWhiteSpace(propertyAddress);
        ArgumentNullException.ThrowIfNull(geoLocation);

        if (income < 0) throw new ArgumentOutOfRangeException(nameof(income), "Income cannot be negative.");
        if (loanAmount <= 0) throw new ArgumentOutOfRangeException(nameof(loanAmount), "Loan amount must be positive.");

        var application = new MortgageApplication
        {
            Id = Guid.NewGuid(),
            ApplicantId = applicantId,
            SsnHash = ssnHash,
            FullName = fullName,
            Income = income,
            PropertyAddress = propertyAddress.Trim(),
            LoanAmount = loanAmount,
            SubmissionTimestamp = submissionTimestamp,
            GeoLocation = geoLocation,
            Status = ApplicationStatus.Pending,
            CreatedAt = DateTime.UtcNow
        };

        application._domainEvents.Add(
            new MortgageApplicationSubmittedEvent(application.Id, applicantId, ssnHash));

        return application;
    }

    public void ApplyFraudDecision(RiskBand riskBand)
    {
        Status = riskBand == RiskBand.High
            ? ApplicationStatus.FlaggedForReview
            : ApplicationStatus.Processed;
        UpdatedAt = DateTime.UtcNow;

        if (riskBand == RiskBand.High)
        {
            _domainEvents.Add(new FraudDetectedEvent(Id, ApplicantId, riskBand));
        }
    }

    public void ClearDomainEvents() => _domainEvents.Clear();
}

public enum ApplicationStatus
{
    Pending = 0,
    Processed = 1,
    FlaggedForReview = 2,
    Rejected = 3
}
